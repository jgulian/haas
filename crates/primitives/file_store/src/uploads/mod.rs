//! HTTP uploads live under their own prefix in the file store.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Json, Router, routing};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use super::{FileStore, StoreFault};

/// The most bytes one upload holds, 1 GiB.
const UPLOAD_LIMIT: u64 = 1024 * 1024 * 1024;

/// The opaque identifier returned by a successful upload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UploadId(Uuid);

impl UploadId {
    /// Only server-generated upload keys are addressable through this API.
    fn key(self) -> String {
        format!("uploads/{}", self.0)
    }

    /// Copies the upload to a new file. A deleted or unknown ID fails the fetch.
    pub async fn fetch(
        self,
        store: &impl FileStore,
        to: &std::path::Path,
    ) -> Result<(), StoreFault> {
        store.fetch(&self.key(), to).await
    }

    /// Whether `store` holds this upload: false for a deleted or unknown ID.
    pub async fn exists(self, store: &impl FileStore) -> Result<bool, StoreFault> {
        store.contains(&self.key()).await
    }
}

/// Routes for creating and deleting uploads in `store`.
pub fn router<F: FileStore + 'static>(store: Arc<F>) -> Router {
    Router::new()
        .route("/", routing::post(upload::<F>))
        .route("/{upload}", routing::delete(delete_upload::<F>))
        .with_state(store)
}

/// The response to a completed upload.
#[derive(Serialize)]
struct UploadResponse {
    upload: UploadId,
}

/// Streams the raw body to a temporary file, publishing it only once the
/// whole request has arrived. Dropping the temporary path always removes it.
/// A body past [`UPLOAD_LIMIT`] is a 413 as soon as it goes past it, and
/// nothing of it is published.
async fn upload<F: FileStore>(
    State(store): State<Arc<F>>,
    body: Body,
) -> Result<(StatusCode, Json<UploadResponse>), StatusCode> {
    let (file, path) = NamedTempFile::new()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .into_parts();
    let mut file = File::from_std(file);
    let mut chunks = body.into_data_stream();
    let mut received = 0;
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(|_| StatusCode::BAD_REQUEST)?;
        received += chunk.len() as u64;
        if received > UPLOAD_LIMIT {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }

        file.write_all(&chunk)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    file.flush()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let upload = UploadId(Uuid::new_v4());
    store
        .put(&upload.key(), &path)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok((StatusCode::CREATED, Json(UploadResponse { upload })))
}

/// Deletes an upload if present. Axum rejects malformed identifiers with 400.
async fn delete_upload<F: FileStore>(
    State(store): State<Arc<F>>,
    Path(upload): Path<UploadId>,
) -> Result<StatusCode, StatusCode> {
    store
        .delete(&upload.key())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(StatusCode::NO_CONTENT)
}
