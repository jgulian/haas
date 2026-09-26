use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};
use tracing::instrument;

use super::{
    OP_TIMEOUT,
    config::Config,
    process::{checked, shell_path},
    qmp::{Qmp, poll},
};
use crate::workspace::{
    helpers::{copy_sync, sync_file},
    layout::{SlotFiles, VmDirectory},
};

#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    pub(super) config: Config,
    pub(super) qemu_version: Value,
    generation: u64,
}

/// Captures a stopped guest into an empty slot; failure cancels the migration so it may resume.
pub(super) async fn save(
    qmp: &Qmp,
    directory: &VmDirectory,
    slot: &SlotFiles,
    config: &Config,
    qemu_version: &Value,
    generation: u64,
) -> Result<()> {
    let saved = write(qmp, directory, slot, config, qemu_version, generation).await;
    if saved.is_err() {
        cancel_migration(qmp).await?;
    }

    saved
}

async fn write(
    qmp: &Qmp,
    directory: &VmDirectory,
    slot: &SlotFiles,
    config: &Config,
    qemu_version: &Value,
    generation: u64,
) -> Result<()> {
    migrate(qmp, slot).await?;
    copy_disks(directory, slot).await?;

    let mut config = config.clone();
    config.ssh.identity_file = None;
    let manifest = Manifest {
        config,
        qemu_version: qemu_version.clone(),
        generation,
    };
    commit(&manifest, directory, slot).await
}

/// Makes every slot file and the slot's directory entry durable.
#[instrument(name = "publish", skip_all)]
async fn commit(manifest: &Manifest, directory: &VmDirectory, slot: &SlotFiles) -> Result<()> {
    sync_file(slot.memory()).await?;
    tokio::fs::write(slot.manifest(), serde_json::to_vec_pretty(manifest)?).await?;
    sync_file(slot.manifest()).await?;
    sync_file(slot.path()).await?;

    sync_file(directory.path()).await
}

#[instrument(skip_all)]
async fn migrate(qmp: &Qmp, slot: &SlotFiles) -> Result<()> {
    let done = slot.memory_done();
    let uri = format!(
        "exec:cat > {} && touch {}",
        shell_path(&slot.memory())?,
        shell_path(&done)?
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
        while !done.exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("migration writer did not finish")
}

/// Completed outgoing migration flushes block devices; CPUs stay stopped until both are copied.
#[instrument(skip_all)]
async fn copy_disks(directory: &VmDirectory, slot: &SlotFiles) -> Result<()> {
    let runtime = directory.runtime();
    copy_sync(runtime.disk(), slot.disk()).await?;
    copy_sparse(&runtime.workspace_disk(), &slot.workspace_disk()).await?;

    sync_file(slot.workspace_disk()).await
}

/// Shares blocks where the host filesystem supports reflinks, else copies only allocated data.
async fn copy_sparse(source: &Path, target: &Path) -> Result<()> {
    checked(
        Command::new("cp")
            .arg("--reflink=auto")
            .arg("--sparse=always")
            .arg(source)
            .arg(target),
    )
    .await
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

/// Copies a slot's disks into a new runtime directory and returns the manifest to launch from.
#[instrument(skip_all)]
pub(super) async fn unpack(
    directory: &VmDirectory,
    slot: &SlotFiles,
    attached: bool,
) -> Result<Manifest> {
    let mut manifest: Manifest = serde_json::from_slice(
        &tokio::fs::read(slot.manifest())
            .await
            .context("Read checkpoint manifest")?,
    )?;
    ensure!(
        manifest.config.socket_network == attached,
        "Checkpoint network attachment does not match; socket checkpoints require an attachment"
    );
    let runtime = directory.runtime();
    tokio::fs::create_dir(runtime.path()).await?;
    tokio::fs::copy(slot.disk(), runtime.disk()).await?;
    copy_sparse(&slot.workspace_disk(), &runtime.workspace_disk()).await?;

    let identity = directory.image().identity();
    if tokio::fs::try_exists(&identity).await? {
        manifest.config.ssh.identity_file = Some(identity);
    }

    Ok(manifest)
}

/// Streams saved memory into QEMU started with `-incoming defer`, then resumes it.
#[instrument(skip_all)]
pub(super) async fn load(qmp: &Qmp, slot: &SlotFiles) -> Result<()> {
    let uri = format!("exec:cat {}", shell_path(&slot.memory())?);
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
