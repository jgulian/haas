//! Creating and deleting workspaces, and reading what their VMs used. The workspace manager
//! builds and cleans them up.

use std::sync::Arc;

use axum::{
    Json,
    extract::{Multipart, Path, State, multipart::Field},
    http::StatusCode,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use tokio::{fs::File, io::AsyncWriteExt};
use uuid::Uuid;

use super::error::ApiError;
use crate::{
    database::{Consistency, Database, Keyed, WorkspaceId},
    file_store::{FileStore, ObjectKey},
    vm::Usage,
};

/// The `config` part of a create request.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceConfig {
    #[serde(default)]
    consistency: Consistency,
    idempotency_key: Option<String>,
    setup: Option<String>,
}

/// `POST /workspaces`: a multipart body with a `config` part, then an optional `archive` part.
/// The archive is stored before the row is inserted, and deleted again when no new row points
/// at it.
pub(super) async fn create(
    State(database): State<Database>,
    State(file_store): State<Arc<dyn FileStore>>,
    mut multipart: Multipart,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let config = match multipart.next_field().await? {
        Some(field) if field.name() == Some("config") => {
            serde_json::from_slice::<WorkspaceConfig>(&field.bytes().await?)
                .map_err(|error| ApiError::bad_request(format!("Invalid config: {error}")))?
        }
        _ => return Err(ApiError::bad_request("The first part must be `config`")),
    };
    let archive = match multipart.next_field().await? {
        None => None,
        Some(field) if field.name() == Some("archive") => Some(receive(field).await?),
        Some(_) => return Err(ApiError::bad_request("The second part must be `archive`")),
    };
    if multipart.next_field().await?.is_some() {
        return Err(ApiError::bad_request("Expected at most two parts"));
    }

    let key = match &archive {
        Some(file) => {
            let key = ObjectKey::new(format!("archives/{}.tar.gz", Uuid::new_v4()))?;
            file_store.put_file(&key, file.path()).await?;
            Some(key)
        }
        None => None,
    };
    let created = database
        .create_workspace(
            key.as_ref().map(ObjectKey::as_str),
            config.setup.as_deref(),
            config.consistency,
            config.idempotency_key.as_deref(),
        )
        .await;
    let (status, id) = match created {
        Ok(Keyed::Created(id)) => (StatusCode::CREATED, id),
        Ok(Keyed::Existing(id)) => {
            if let Some(key) = &key {
                file_store.delete(key).await?;
            }
            (StatusCode::OK, id)
        }
        Err(error) => {
            if let Some(key) = &key {
                file_store.delete(key).await?;
            }
            return Err(error.into());
        }
    };

    Ok((status, Json(json!({ "workspace_id": id }))))
}

/// Streams an uploaded part to a temporary file, which is deleted when dropped.
async fn receive(mut field: Field<'_>) -> Result<NamedTempFile, ApiError> {
    let temporary = NamedTempFile::new()?;
    let mut file = File::from_std(temporary.reopen()?);
    while let Some(chunk) = field.chunk().await? {
        file.write_all(&chunk).await?;
    }
    file.sync_all().await?;

    Ok(temporary)
}

/// `GET /workspaces/{id}/usage`: what the workspace's VM has used on the host, as of its newest
/// answer or save, across every thread on it.
pub(super) async fn usage(
    State(database): State<Database>,
    Path(id): Path<WorkspaceId>,
) -> Result<Json<Usage>, ApiError> {
    let usage = database
        .workspace_usage(id)
        .await?
        .ok_or_else(|| ApiError::not_found("No such workspace"))?;

    Ok(Json(usage))
}

/// `DELETE /workspaces/{id}`: marks the workspace and its threads dead.
pub(super) async fn delete(
    State(database): State<Database>,
    Path(id): Path<WorkspaceId>,
) -> Result<StatusCode, ApiError> {
    if database.workspace(id).await?.is_none() {
        return Err(ApiError::not_found("No such workspace"));
    }
    database.mark_workspace_dead(id).await?;

    Ok(StatusCode::NO_CONTENT)
}
