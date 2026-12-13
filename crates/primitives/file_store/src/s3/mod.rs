//! Durable files in an S3 bucket.

#[cfg(test)]
mod tests;

use std::path::Path;

use aws_sdk_s3::Client;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::primitives::{ByteStream, Length};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tempfile::NamedTempFile;
use tokio::fs::File;
use tokio::io::{self, AsyncWriteExt};

use super::{FileStore, StoreFault, check_key, deserialize, publish, serialize};

/// Stream disk images in 64 MiB parts. Tests use S3's minimum part size.
const PART_SIZE: u64 = if cfg!(test) { 5 } else { 64 } * 1024 * 1024;

/// The local file or encoded S3 copy source for a multipart transfer.
enum Source<'a> {
    File(&'a Path),
    Object(&'a str),
}

/// A client for the immutable files under one directory of an S3 bucket.
pub struct S3FileStore {
    client: Client,
    bucket: String,
    root: String,
}

impl S3FileStore {
    /// Opens an existing bucket. An empty prefix uses the whole bucket.
    pub fn open(client: Client, bucket: &str, prefix: &str) -> Self {
        Self {
            client,
            bucket: bucket.to_owned(),
            root: directory(prefix),
        }
    }

    /// The object name in the bucket for a store-relative key.
    fn name(&self, key: &str) -> String {
        check_key(key);

        format!("{}{key}", self.root)
    }

    /// A missing key has no size. Other failures, including permission errors, are store faults.
    async fn size(&self, key: &str) -> Result<Option<u64>, StoreFault> {
        match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(self.name(key))
            .send()
            .await
        {
            Ok(head) => Ok(Some(
                head.content_length()
                    .and_then(|size| size.try_into().ok())
                    .ok_or(StoreFault)?,
            )),
            Err(error) if error.as_service_error().is_some_and(|e| e.is_not_found()) => Ok(None),
            Err(_) => Err(StoreFault),
        }
    }

    /// Publishes a large file only after all its parts are present. On failure, asks
    /// S3 to discard the parts before returning the fault or reporting a duplicate.
    async fn multipart(&self, key: &str, source: Source<'_>, size: u64) -> Result<(), StoreFault> {
        let name = self.name(key);
        let upload = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(&name)
            .send()
            .await
            .map_err(|_| StoreFault)?;
        let id = upload.upload_id().ok_or(StoreFault)?;

        let Ok(parts) = self.parts(&name, id, source, size).await else {
            self.abort(&name, id).await;
            return Err(StoreFault);
        };
        let completed = self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(&name)
            .upload_id(id)
            .multipart_upload(parts)
            .if_none_match("*")
            .send()
            .await;
        if let Err(error) = completed {
            self.abort(&name, id).await;
            return Err(write_fault(error));
        }

        Ok(())
    }

    /// Best effort since the same failure may also prevent cleanup.
    async fn abort(&self, name: &str, id: &str) {
        let _ = self
            .client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(name)
            .upload_id(id)
            .send()
            .await;
    }

    /// Streams one range at a time or copies it within S3. Grow the ranges
    /// for large disks to stay within S3's 10,000 part limit.
    async fn parts(
        &self,
        name: &str,
        id: &str,
        source: Source<'_>,
        size: u64,
    ) -> Result<CompletedMultipartUpload, StoreFault> {
        let part_size = PART_SIZE.max(size.div_ceil(10_000));
        let mut upload = CompletedMultipartUpload::builder();
        for index in 0..size.div_ceil(part_size) {
            let number = index as i32 + 1;
            let start = index * part_size;
            let end = (start + part_size).min(size);
            let tag = match source {
                Source::File(path) => {
                    let body = ByteStream::read_from()
                        .path(path)
                        .offset(start)
                        .length(Length::Exact(end - start))
                        .build()
                        .await
                        .map_err(|_| StoreFault)?;
                    self.client
                        .upload_part()
                        .bucket(&self.bucket)
                        .key(name)
                        .upload_id(id)
                        .part_number(number)
                        .body(body)
                        .send()
                        .await
                        .map_err(|_| StoreFault)?
                        .e_tag
                }
                Source::Object(from) => self
                    .client
                    .upload_part_copy()
                    .bucket(&self.bucket)
                    .key(name)
                    .upload_id(id)
                    .part_number(number)
                    .copy_source(from)
                    .copy_source_range(format!("bytes={start}-{}", end - 1))
                    .send()
                    .await
                    .map_err(|_| StoreFault)?
                    .copy_part_result
                    .and_then(|part| part.e_tag),
            };
            let part = CompletedPart::builder()
                .part_number(number)
                .e_tag(tag.ok_or(StoreFault)?)
                .build();
            upload = upload.parts(part);
        }

        Ok(upload.build())
    }

    /// Writes the stream only if the key is still unused.
    async fn upload(&self, key: &str, body: ByteStream) -> Result<(), StoreFault> {
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(self.name(key))
            .if_none_match("*")
            .body(body)
            .send()
            .await
            .map_err(write_fault)?;

        Ok(())
    }

    /// Streams the stored bytes without buffering a whole disk in memory.
    async fn download(&self, key: &str) -> Result<ByteStream, StoreFault> {
        let response = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.name(key))
            .send()
            .await
            .map_err(|_| StoreFault)?;

        Ok(response.body)
    }
}

/// Terminate nonempty prefixes with a slash so directory `1` excludes `10`.
fn directory(prefix: &str) -> String {
    check_key(prefix);
    let mut directory = prefix.trim_end_matches('/').to_owned();
    if !directory.is_empty() {
        directory.push('/');
    }

    directory
}

/// S3 rejects a conditional write when the destination exists, a broken store invariant.
fn write_fault<E>(error: SdkError<E>) -> StoreFault {
    assert!(
        !error
            .raw_response()
            .is_some_and(|response| response.status().as_u16() == 412),
        "A file is never written over"
    );

    StoreFault
}

impl FileStore for S3FileStore {
    async fn put(&self, key: &str, from: &Path) -> Result<(), StoreFault> {
        let body = ByteStream::from_path(from).await.map_err(|_| StoreFault)?;

        let size = body.size_hint().1.expect("A file stream has a known size");
        if size > PART_SIZE {
            return self.multipart(key, Source::File(from), size).await;
        }

        self.upload(key, body).await
    }

    async fn fetch(&self, key: &str, to: &Path) -> Result<(), StoreFault> {
        let mut body = self.download(key).await?.into_async_read();
        let directory = to.parent().expect("A fetch writes into a directory");
        let temp = NamedTempFile::new_in(directory).map_err(|_| StoreFault)?;
        let mut file = File::from_std(temp.reopen().map_err(|_| StoreFault)?);
        io::copy(&mut body, &mut file)
            .await
            .map_err(|_| StoreFault)?;
        file.flush().await.map_err(|_| StoreFault)?;
        file.sync_all().await.map_err(|_| StoreFault)?;

        publish(temp, to).map_err(|_| StoreFault)
    }

    async fn copy(&self, from: &str, to: &str) -> Result<(), StoreFault> {
        let name = self.name(from);
        let source = format!(
            "{}/{}",
            self.bucket,
            utf8_percent_encode(&name, NON_ALPHANUMERIC)
        );

        let size = self.size(from).await?.ok_or(StoreFault)?;
        if size > PART_SIZE {
            return self.multipart(to, Source::Object(&source), size).await;
        }

        self.client
            .copy_object()
            .bucket(&self.bucket)
            .key(self.name(to))
            .copy_source(source)
            .if_none_match("*")
            .send()
            .await
            .map_err(write_fault)?;

        Ok(())
    }

    async fn contains(&self, key: &str) -> Result<bool, StoreFault> {
        Ok(self.size(key).await?.is_some())
    }

    async fn delete(&self, key: &str) -> Result<(), StoreFault> {
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(self.name(key))
            .send()
            .await
            .map_err(|_| StoreFault)?;

        Ok(())
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreFault> {
        let mut pages = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(format!("{}{}", self.root, directory(prefix)))
            .into_paginator()
            .send();
        let mut keys = Vec::new();
        while let Some(page) = pages.next().await {
            for object in page.map_err(|_| StoreFault)?.contents() {
                let key = object
                    .key()
                    .and_then(|name| name.strip_prefix(&self.root))
                    .ok_or(StoreFault)?;
                keys.push(key.to_owned());
            }
        }
        keys.sort();

        Ok(keys)
    }

    async fn put_object(
        &self,
        key: &str,
        object: &(impl Serialize + Sync),
    ) -> Result<(), StoreFault> {
        self.upload(key, ByteStream::from(serialize(object))).await
    }

    async fn fetch_object<Object: DeserializeOwned>(
        &self,
        key: &str,
    ) -> Result<Object, StoreFault> {
        let bytes = self
            .download(key)
            .await?
            .collect()
            .await
            .map_err(|_| StoreFault)?
            .into_bytes();

        Ok(deserialize(&bytes))
    }
}
