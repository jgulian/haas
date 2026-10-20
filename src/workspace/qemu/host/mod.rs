//! Host command, polling and timeout helpers shared by every part of the QEMU backend.
pub(super) mod qemu_img;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, ensure};
use std::{future::Future, path::Path, time::Duration};

use super::process::guest::quote;
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

/// Bounds host commands, guest commands and checkpoint waits.
pub(super) const OP_TIMEOUT: Duration = Duration::from_secs(300);

/// Bounds one QMP or guest agent request.
pub(super) const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) const QMP_STARTUP_TIMEOUT: Duration = Duration::from_secs(15);

pub(super) const QMP_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Runs a host command to completion.
///
/// # Errors
/// - The command cannot start, exceeds [`OP_TIMEOUT`], or exits unsuccessfully; the
///   error includes its stderr.
pub(super) async fn checked(cmd: &mut Command) -> Result<()> {
    let out = timeout(OP_TIMEOUT, cmd.kill_on_drop(true).output())
        .await
        .context("host command timed out")??;
    ensure!(
        out.status.success(),
        "host command failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

/// Retries `attempt` every poll interval until it yields a value.
///
/// # Errors
/// - `attempt` fails, or `limit` elapses; the timeout error carries `message`.
pub(super) async fn poll<T, F>(
    limit: Duration,
    message: &'static str,
    mut attempt: impl FnMut() -> F,
) -> Result<T>
where
    F: Future<Output = Result<Option<T>>>,
{
    timeout(limit, async {
        loop {
            if let Some(value) = attempt().await? {
                return Ok(value);
            }

            sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .context(message)?
}

/// Single-quotes a path for `sh`, as QEMU runs `exec:` migration URIs through it.
pub(super) fn shell_path(path: &Path) -> Result<String> {
    let text = path
        .to_str()
        .context("QEMU migration requires UTF-8 paths")?;

    Ok(quote(text))
}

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
