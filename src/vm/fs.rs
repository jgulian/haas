//! Durable file operations: sync after write and publish without replacing.
use anyhow::{Context, Result};
use std::path::Path;

#[cfg(test)]
#[path = "../../tests/autogen/vm_fs.rs"]
mod tests;

pub(super) async fn sync_file(path: impl AsRef<Path>) -> Result<()> {
    tokio::fs::File::open(path).await?.sync_all().await?;

    Ok(())
}

pub(super) async fn copy_sync(
    source: impl AsRef<Path> + Send + Sync,
    target: impl AsRef<Path> + Send + Sync,
) -> Result<()> {
    tokio::fs::copy(source, &target).await?;

    sync_file(target).await
}

// Linux renameat2 prevents replacing a destination created by another writer.
pub(super) fn publish(source: &Path, destination: &Path) -> Result<()> {
    rustix::fs::renameat_with(
        rustix::fs::CWD,
        source,
        rustix::fs::CWD,
        destination,
        rustix::fs::RenameFlags::NOREPLACE,
    )
    .context("publish checkpoint/image without overwriting")?;

    Ok(())
}
