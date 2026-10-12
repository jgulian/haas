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
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
};
use uuid::Uuid;

use super::error::ApiError;
use std::sync::Arc;

use crate::file_store::{FileStore, ObjectKey};

/// How much of a download is read and sent at a time.
const CHUNK: usize = 64 * 1024;

/// The file-store key behind a file ID, which must be a UUID.
pub(super) fn key(id: &str) -> Result<ObjectKey, ApiError> {
    let id = Uuid::parse_str(id).map_err(|_| ApiError::not_found("No such file"))?;
    Ok(ObjectKey::new(format!("files/{id}"))?)
}

/// `POST /files`: stores the request body as a new file and answers with its key.
pub(super) async fn upload(
    State(file_store): State<Arc<dyn FileStore>>,
    body: Body,
) -> Result<(StatusCode, Json<Value>), ApiError> {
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

    Ok((StatusCode::CREATED, Json(json!({ "key": key.as_str() }))))
}

/// `GET /files/{id}`: streams the file `files/{id}`.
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
