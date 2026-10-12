//! Files a client moves through the file store: uploads it then writes into a workspace with
//! `write_file`, and downloads of what `read_file` and `snapshot` copied out. Every key is
//! `files/<uuid>`, so these routes never reach the rest of the store.

use axum::{
    Json,
    body::{Body, Bytes},
    extract::{Path, State},
    http::StatusCode,
};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::Serialize;
use tempfile::NamedTempFile;
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
};
use utoipa::ToSchema;
use uuid::Uuid;

use std::sync::Arc;

use super::error::{ApiError, ErrorBody};
use crate::file_store::{FileStore, ObjectKey};

/// How much of a download is read and sent at a time.
const CHUNK: usize = 64 * 1024;

/// The file-store key behind a file ID, which must be a UUID.
pub(super) fn key(id: &str) -> Result<ObjectKey, ApiError> {
    let id = Uuid::parse_str(id).map_err(|_| ApiError::not_found("No such file"))?;
    Ok(ObjectKey::new(format!("files/{id}"))?)
}

#[derive(Serialize, ToSchema)]
pub(super) struct Uploaded {
    /// `files/<id>`, for `write_file`; `GET /files/{id}` reads it back.
    key: String,
}

/// Upload a file: store the request body as a new file.
#[utoipa::path(
    post,
    path = "/files",
    operation_id = "upload_file",
    request_body(content_type = "application/octet-stream", description = "The file's bytes"),
    responses(
        (status = 201, body = Uploaded, description = "Stored"),
        (status = 400, body = ErrorBody, description = "The body couldn't be read"),
    ),
)]
pub(super) async fn upload(
    State(file_store): State<Arc<dyn FileStore>>,
    body: Body,
) -> Result<(StatusCode, Json<Uploaded>), ApiError> {
    let temporary = NamedTempFile::new()?;
    let mut file = File::from_std(temporary.reopen()?);
    let mut chunks = body.into_data_stream();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(|error| ApiError::bad_request(error.to_string()))?;
        file.write_all(&chunk).await?;
    }
    file.sync_all().await?;
    let key = ObjectKey::new(format!("files/{}", Uuid::new_v4()))?;
    file_store.put_file(&key, temporary.path()).await?;

    let uploaded = Uploaded {
        key: key.as_str().to_owned(),
    };

    Ok((StatusCode::CREATED, Json(uploaded)))
}

/// Download the file `files/{id}`, which `read_file`, `snapshot` or an upload stored.
#[utoipa::path(
    get,
    path = "/files/{id}",
    operation_id = "download_file",
    params(("id" = Uuid, Path)),
    responses(
        (status = 200, content_type = "application/octet-stream", description = "The file's bytes"),
        (status = 404, body = ErrorBody, description = "No such file"),
    ),
)]
pub(super) async fn download(
    State(file_store): State<Arc<dyn FileStore>>,
    Path(id): Path<String>,
) -> Result<Body, ApiError> {
    let key = key(&id)?;
    if !file_store.exists(&key).await? {
        return Err(ApiError::not_found("No such file"));
    }
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("file");
    file_store.get_file(&key, &path).await?;
    let file = File::open(&path).await?;
    // The open file keeps its bytes readable after the directory is removed with the stream.
    let chunks = stream::try_unfold((file, directory), |(mut file, directory)| async move {
        let mut buffer = vec![0; CHUNK];
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            return Ok::<_, std::io::Error>(None);
        }
        buffer.truncate(read);
        Ok(Some((Bytes::from(buffer), (file, directory))))
    });

    Ok(Body::from_stream(chunks.into_stream()))
}
