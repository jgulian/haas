//! Copies files and snapshots between the guest's workspace and the file store through
//! `files.py`, sent with `python3 -c` through [`Guest`], and turns what the workspace's files refuse
//! into a [`FileError`] answer. Uses the runner's retries, since every copy is safe to repeat.
//! Start at [`read_file`].

#[cfg(test)]
mod tests;

use std::path::Path;

use anyhow::{Context, Result, bail};
use serde_json::json;
use tempfile::NamedTempFile;
use tracing::instrument;
use uuid::Uuid;

use super::{
    runner::retried,
    vm::{CommandOutput, qemu::Guest, quote},
};
use crate::{
    file_store::{FileStore, ObjectKey},
    timing::FILE_TRANSFER_LIMIT,
    tools::{FileError, WorkspaceResult},
};

const FILES: &str = include_str!("files.py");

/// The exit code `files.py` uses for a refused read or write.
const REFUSED: i32 = 3;

/// Copies the regular file at `path`, relative to `directory`, into the file store under a new
/// key. What the workspace's files refuse is answered with a [`FileError`].
///
/// # Errors
/// - The guest keeps failing or `files.py` fails some other way, or the file store or a host
///   temporary file fails.
pub(super) async fn read_file(
    guest: &Guest,
    store: &dyn FileStore,
    directory: &str,
    path: &str,
) -> Result<WorkspaceResult> {
    let file = NamedTempFile::new()?;
    let command = command("read", directory, path);
    let output = retried(|| async {
        refusal(
            guest
                .exec_files(&command, None, Some(file.path()), FILE_TRANSFER_LIMIT)
                .await?,
        )
    })
    .await?;
    if let Err(refused) = output {
        return Ok(WorkspaceResult::FileError(refused));
    }

    stored(store, file.path()).await
}

/// Replaces the file at `path`, relative to `directory`, with the file-store object `key`,
/// creating its directories. A failed write leaves the old file whole. What the workspace's
/// files refuse is answered with a [`FileError`].
///
/// # Assumptions
/// - `key` names an object in the file store; the API checked it.
///
/// # Errors
/// - The guest keeps failing or `files.py` fails some other way, or the file store or a host
///   temporary file fails.
#[instrument(skip_all)]
pub(super) async fn write_file(
    guest: &Guest,
    store: &dyn FileStore,
    directory: &str,
    path: &str,
    key: &str,
) -> Result<WorkspaceResult> {
    let staging = tempfile::tempdir()?;
    let blob = staging.path().join("blob");
    store.get_file(&ObjectKey::new(key)?, &blob).await?;
    let command = command("write", directory, path);
    let output = retried(|| async {
        refusal(
            guest
                .exec_files(&command, Some(&blob), None, FILE_TRANSFER_LIMIT)
                .await?,
        )
    })
    .await?;

    Ok(match output {
        Ok(()) => WorkspaceResult::Written,
        Err(refused) => WorkspaceResult::FileError(refused),
    })
}

/// Copies a gzip tarball of `directory`'s files that `include` selects and `exclude`
/// doesn't, as `files.py`'s `files` matches them, into the file store under a new key. A
/// snapshot the guest fails is answered with an error carrying its stderr.
///
/// # Errors
/// - The guest keeps failing, or the file store or a host temporary file fails.
pub(super) async fn snapshot(
    guest: &Guest,
    store: &dyn FileStore,
    directory: &str,
    include: &[String],
    exclude: &[String],
) -> Result<WorkspaceResult> {
    let file = NamedTempFile::new()?;
    let options = json!({ "include": include, "exclude": exclude }).to_string();
    let command = command("snapshot", directory, &options);
    let output =
        retried(|| guest.exec_files(&command, None, Some(file.path()), FILE_TRANSFER_LIMIT))
            .await?;
    if !output.success() {
        return Ok(WorkspaceResult::Error(output.stderr.trim().to_owned()));
    }

    stored(store, file.path()).await
}

fn command(operation: &str, directory: &str, argument: &str) -> String {
    format!(
        "python3 -c {} {operation} {} {}",
        quote(FILES),
        quote(directory),
        quote(argument)
    )
}

/// Reads how a `read` or `write` ended: done, or refused with a [`FileError`].
///
/// # Errors
/// - `files.py` failed in a way that isn't a refusal; the caller retries it.
fn refusal(output: CommandOutput) -> Result<Result<(), FileError>> {
    match output.exit_code {
        0 => Ok(Ok(())),
        REFUSED => {
            Ok(Err(serde_json::from_str(&output.stderr)
                .context("Read the refusal files.py printed")?))
        }
        code => bail!("files.py failed (exit {code}): {}", output.stderr),
    }
}

/// Puts the host file at `path` into the file store under a new key.
///
/// # Errors
/// - The file store or the host file fails.
pub(super) async fn stored(store: &dyn FileStore, path: &Path) -> Result<WorkspaceResult> {
    let size = std::fs::metadata(path)?.len();
    let key = ObjectKey::new(format!("files/{}", Uuid::new_v4()))?;
    store.put_file(&key, path).await?;

    Ok(WorkspaceResult::File {
        key: key.as_str().to_owned(),
        size,
    })
}
