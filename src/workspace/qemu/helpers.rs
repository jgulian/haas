use anyhow::Result;
use std::path::Path;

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
