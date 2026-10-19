//! Creating and deleting workspaces, and reading what their VMs used. The workspace manager
//! builds and cleans them up.

#[cfg(test)]
mod tests;

use std::{
    net::SocketAddr,
    num::{NonZeroU16, NonZeroU32},
    sync::Arc,
};

use axum::{
    Json,
    extract::{Multipart, Path, State, multipart::Field},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use tokio::{fs::File, io::AsyncWriteExt};
use utoipa::ToSchema;
use uuid::Uuid;

use super::error::{ApiError, ErrorBody};
use crate::{
    database::{Consistency, Database, DeviceConfig, Gpu, Keyed, Resources, Usage, WorkspaceId},
    file_store::{FileStore, ObjectKey},
    workspace::{
        capabilities::{Capabilities, CodexExecServer, Hibernation, Network, NetworkPolicy},
        qemu::Recipe,
    },
};

/// The `config` part of a create request.
#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct WorkspaceConfig {
    #[serde(default)]
    consistency: Consistency,
    /// A retry with the same key gets the workspace the first attempt created.
    idempotency_key: Option<String>,
    /// A shell script run once as root in the workspace directory, after the archive is in
    /// place and before any thread runs. A failing script leaves the workspace being built again
    /// until it succeeds.
    setup: Option<String>,
    #[serde(default)]
    network: NetworkConfig,
    #[serde(default)]
    resources: ResourcesConfig,
    /// What the workspace's VM is built from; without it, the deployment's default image.
    image: Option<Recipe>,
}

/// Which names the workspace's guest may open TCP connections to, read from the TLS server
/// name or HTTP `Host` each connection carries, and which addresses its caller answers instead.
/// Each name is a domain name, matched exactly. Whatever the names admit, a connection to the
/// service's host or the networks around it (loopback, private, link-local and shared
/// addresses, or a name that resolves to one) is refused; `routes` reach services there. A
/// refused connection is reset. DNS is always answered. Fixed when the workspace is created.
#[derive(Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct NetworkConfig {
    /// When present, only these names are allowed, and connections without a name, such as
    /// those to a bare IP address or that hide their name with Encrypted Client Hello, are
    /// refused.
    allow: Option<Vec<String>>,
    /// Names refused even when `allow` lists them.
    #[serde(default)]
    deny: Vec<String>,
    /// Addresses, each an IP address and port such as `10.0.0.5:22`, whose connections go to
    /// the workspace's tunnel instead of the network, whatever `allow` and `deny` say. While no
    /// client holds the tunnel, they are reset.
    #[serde(default)]
    #[schema(value_type = Vec<String>)]
    routes: Vec<SocketAddr>,
}

/// How large the workspace's VM is. Each size left out takes the service's default. A workspace
/// waits until a workspace service host has room for it, so one larger than every host never
/// starts. Fixed when the workspace is created.
#[derive(Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ResourcesConfig {
    /// Virtual CPUs.
    #[schema(value_type = Option<u16>, minimum = 1)]
    cpus: Option<NonZeroU16>,
    /// Memory, in MiB.
    #[schema(value_type = Option<u32>, minimum = 1)]
    memory_mib: Option<NonZeroU32>,
    /// GPUs passed through to the guest. No host passes GPUs through yet, so a workspace with
    /// one is created but never starts.
    gpu: Option<Gpu>,
}

impl ResourcesConfig {
    /// The size asked for, with defaults for what was left out.
    fn resources(&self) -> Resources {
        let defaults = Resources::default();

        Resources {
            cpus: self.cpus.unwrap_or(defaults.cpus),
            memory_mib: self.memory_mib.unwrap_or(defaults.memory_mib),
        }
    }
}

/// The multipart body of a create request, whose parts must come in this order.
#[derive(ToSchema)]
#[expect(
    dead_code,
    reason = "describes the body, which `create` reads one part at a time"
)]
pub(super) struct CreateWorkspace {
    config: WorkspaceConfig,
    /// A gzip tarball of the files the workspace starts with; without it, it starts empty.
    #[schema(value_type = Option<String>, format = Binary)]
    archive: Option<Vec<u8>>,
}

#[derive(Serialize, ToSchema)]
pub(super) struct WorkspaceCreated {
    workspace_id: WorkspaceId,
}

/// Create a workspace.
///
/// The archive is stored before the row is inserted, and deleted again when no new row points
/// at it.
#[utoipa::path(
    post,
    path = "/workspaces",
    operation_id = "create_workspace",
    request_body(content = CreateWorkspace, content_type = "multipart/form-data"),
    responses(
        (status = 201, body = WorkspaceCreated, description = "Created"),
        (status = 200, body = WorkspaceCreated, description = "Created earlier with the same idempotency key"),
        (status = 400, body = ErrorBody, description = "The body is malformed"),
    ),
)]
pub(super) async fn create(
    State(database): State<Database>,
    State(file_store): State<Arc<dyn FileStore>>,
    mut multipart: Multipart,
) -> Result<(StatusCode, Json<WorkspaceCreated>), ApiError> {
    let config = match multipart.next_field().await? {
        Some(field) if field.name() == Some("config") => {
            serde_json::from_slice::<WorkspaceConfig>(&field.bytes().await?)
                .map_err(|error| ApiError::bad_request(format!("Invalid config: {error}")))?
        }
        _ => return Err(ApiError::bad_request("The first part must be `config`")),
    };
    let device_config = DeviceConfig {
        resources: config.resources.resources(),
        gpu: config.resources.gpu,
        capabilities: Capabilities {
            network: Some(
                NetworkPolicy::new(config.network.allow, config.network.deny)
                    .and_then(|policy| Network::new(policy, config.network.routes))
                    .map_err(|error| ApiError::bad_request(format!("Invalid network: {error}")))?,
            ),
            hibernation: Some(Hibernation::default()),
            codex_exec_server: Some(CodexExecServer::default()),
        },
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
            &device_config,
            config.image.as_ref(),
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

    Ok((status, Json(WorkspaceCreated { workspace_id: id })))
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

/// Read what the workspace's VM has used on the host, as of its newest answer or save, across
/// every thread on it. A rollback rewinds it with the workspace.
#[utoipa::path(
    get,
    path = "/workspaces/{id}/usage",
    operation_id = "workspace_usage",
    params(("id" = WorkspaceId, Path)),
    responses(
        (status = 200, body = Usage, description = "The usage"),
        (status = 404, body = ErrorBody, description = "No such workspace"),
    ),
)]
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

/// Delete a workspace: mark it and its threads dead. Deleting again succeeds.
#[utoipa::path(
    delete,
    path = "/workspaces/{id}",
    operation_id = "delete_workspace",
    params(("id" = WorkspaceId, Path)),
    responses(
        (status = 204, description = "Deleted"),
        (status = 404, body = ErrorBody, description = "No such workspace"),
    ),
)]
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
