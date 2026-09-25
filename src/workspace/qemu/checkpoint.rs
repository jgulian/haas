use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs::Permissions,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    process::Command,
    time::{sleep, timeout},
};
use tracing::instrument;

use super::{
    OP_TIMEOUT,
    config::Config,
    process::{RuntimeDirectory, checked, shell_path},
    qmp::{Qmp, poll},
    workspace_disk,
};
use crate::workspace::helpers::{copy_sync, publish, sync_file};

#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    pub(super) config: Config,
    pub(super) qemu_version: Value,
    seed: bool,
    identity: bool,
}

/// A new checkpoint path plus a sibling staging directory for atomic publication.
pub(super) struct Destination {
    path: PathBuf,
    parent: PathBuf,
    staging: TempDir,
}

impl Destination {
    pub(super) async fn create(path: &Path) -> Result<Self> {
        ensure!(!path.exists(), "checkpoint destination already exists");
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        tokio::fs::create_dir_all(parent).await?;

        let parent = tokio::fs::canonicalize(parent).await?;
        let path = parent.join(path.file_name().context("checkpoint needs a filename")?);
        let staging = tempfile::Builder::new()
            .prefix(".vmckpt-")
            .tempdir_in(&parent)?;

        Ok(Self {
            path,
            parent,
            staging,
        })
    }
}

/// Captures a stopped guest into `destination`. On failure the migration is
/// cancelled, so the caller may resume the guest.
pub(super) async fn save(
    qmp: &Qmp,
    runtime: &Path,
    config: &Config,
    qemu_version: &Value,
    destination: Destination,
    hibernate: bool,
) -> Result<()> {
    let saved = write(qmp, runtime, config, qemu_version, &destination, hibernate).await;
    if saved.is_err() {
        cancel_migration(qmp).await?;
    }

    saved
}

async fn write(
    qmp: &Qmp,
    runtime: &Path,
    config: &Config,
    qemu_version: &Value,
    destination: &Destination,
    hibernate: bool,
) -> Result<()> {
    let staging = destination.staging.path();
    migrate(qmp, staging).await?;

    // Completed outgoing migration flushes/inactivates block devices.
    // Keep CPUs stopped until the disk and device state are both captured.
    let manifest = copy_disks(runtime, config, qemu_version, staging, hibernate).await?;
    commit(&manifest, destination).await
}

/// Makes the staged checkpoint durable, then atomically moves it into place.
#[instrument(name = "publish", skip_all)]
async fn commit(manifest: &Manifest, destination: &Destination) -> Result<()> {
    let staging = destination.staging.path();
    sync_file(staging.join("memory.bin")).await?;
    tokio::fs::write(
        staging.join("manifest.json"),
        serde_json::to_vec_pretty(manifest)?,
    )
    .await?;

    sync_file(staging.join("manifest.json")).await?;
    sync_file(staging).await?;
    publish(staging, &destination.path)?;

    sync_file(&destination.parent).await
}

#[instrument(skip_all)]
async fn migrate(qmp: &Qmp, staging: &Path) -> Result<()> {
    let uri = format!(
        "exec:cat > {} && touch {}",
        shell_path(&staging.join("memory.bin"))?,
        shell_path(&staging.join("memory.done"))?
    );
    qmp.execute("migrate", json!({ "uri": uri })).await?;

    poll(OP_TIMEOUT, "checkpoint migration timeout", || async {
        let status = qmp.execute("query-migrate", json!({})).await?;

        match status["status"].as_str() {
            Some("completed") => Ok(Some(())),
            Some("failed" | "cancelled") => bail!("migration failed: {status}"),
            _ => Ok(None),
        }
    })
    .await?;

    timeout(OP_TIMEOUT, async {
        while !staging.join("memory.done").exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("migration writer did not finish")
}

#[instrument(skip_all)]
async fn copy_disks(
    runtime: &Path,
    config: &Config,
    qemu_version: &Value,
    staging: &Path,
    hibernate: bool,
) -> Result<Manifest> {
    copy_sync(runtime.join("disk.qcow2"), staging.join("disk.qcow2")).await?;

    let (source, target) = (
        runtime.join(workspace_disk::FILE),
        staging.join(workspace_disk::FILE),
    );
    if hibernate {
        tokio::fs::hard_link(&source, &target).await?;
    } else {
        // A byte copy would allocate the whole sparse disk.
        checked(
            Command::new("cp")
                .arg("--sparse=always")
                .arg(&source)
                .arg(&target),
        )
        .await?;
    }
    sync_file(&target).await?;

    let seed = runtime.join("seed.img").exists();
    if seed {
        copy_sync(runtime.join("seed.img"), staging.join("seed.img")).await?;
    }

    let mut config = config.clone();
    let identity = config.ssh.identity_file.is_some();
    if let Some(key) = config.ssh.identity_file.take() {
        copy_sync(key, staging.join("identity")).await?;
        tokio::fs::set_permissions(staging.join("identity"), Permissions::from_mode(0o600)).await?;
    }

    Ok(Manifest {
        config,
        qemu_version: qemu_version.clone(),
        seed,
        identity,
    })
}

/// Cancellation is asynchronous: do not restart CPUs while the old
/// migration job is still capturing memory or changing disk state.
async fn cancel_migration(qmp: &Qmp) -> Result<()> {
    qmp.execute("migrate_cancel", json!({})).await?;

    poll(
        OP_TIMEOUT,
        "migration cancellation did not finish",
        || async {
            let state = qmp.execute("query-migrate", json!({})).await?;

            Ok(matches!(
                state["status"].as_str(),
                None | Some("none" | "cancelled" | "failed" | "completed")
            )
            .then_some(()))
        },
    )
    .await
}

/// Copies checkpoint disks into a new runtime directory at `work_dir` and returns
/// the canonical checkpoint path with the manifest to launch from.
#[instrument(skip_all)]
pub(super) async fn unpack(
    checkpoint: &Path,
    work_dir: &Path,
    attached: bool,
) -> Result<(PathBuf, Manifest, RuntimeDirectory)> {
    let path = tokio::fs::canonicalize(checkpoint).await?;

    let mut manifest: Manifest =
        serde_json::from_slice(&tokio::fs::read(path.join("manifest.json")).await?)?;
    ensure!(
        manifest.config.socket_network == attached,
        "Checkpoint network attachment does not match; socket checkpoints require an attachment"
    );
    let work = RuntimeDirectory::create(work_dir)?;
    copy_sync(path.join("disk.qcow2"), work.path().join("disk.qcow2")).await?;

    // The restored guest shares the checkpoint's disk; see `release`.
    tokio::fs::hard_link(
        path.join(workspace_disk::FILE),
        work.path().join(workspace_disk::FILE),
    )
    .await
    .context("Link workspace disk; checkpoint and runtime must share a filesystem")?;
    if manifest.seed {
        copy_sync(path.join("seed.img"), work.path().join("seed.img")).await?;
    }
    if manifest.identity {
        let key = work.path().join("identity");
        copy_sync(path.join("identity"), &key).await?;
        manifest.config.ssh.identity_file = Some(key);
    }

    Ok((path, manifest, work))
}

pub(super) async fn release(checkpoint: &Path) -> Result<()> {
    match tokio::fs::remove_file(checkpoint.join(workspace_disk::FILE)).await {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => Ok(result?),
    }
}

/// Streams saved memory into QEMU started with `-incoming defer`, then resumes it.
#[instrument(skip_all)]
pub(super) async fn load(qmp: &Qmp, checkpoint: &Path) -> Result<()> {
    let uri = format!("exec:cat {}", shell_path(&checkpoint.join("memory.bin"))?);
    qmp.execute("migrate-incoming", json!({ "uri": uri }))
        .await?;

    poll(OP_TIMEOUT, "restore timed out", || async {
        let status = qmp.execute("query-status", json!({})).await?;

        match status["status"].as_str() {
            Some("paused" | "running") => Ok(Some(())),
            Some("internal-error" | "io-error" | "shutdown") => {
                bail!("restore failed: {status}")
            }
            _ => Ok(None),
        }
    })
    .await?;
    qmp.execute("cont", json!({})).await?;

    Ok(())
}
