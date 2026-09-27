use anyhow::{Context, Result, bail, ensure};
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;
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
    helpers::sync_file,
    layout::{
        CheckpointHeader, DiskChains, DiskFiles, OS_DISK, SlotFiles, VmDirectory, WORKSPACE_DISK,
        disk_format,
    },
};

#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    #[serde(flatten)]
    pub(super) header: CheckpointHeader,
    pub(super) config: Config,
    pub(super) qemu_version: Value,
}

/// Creates an empty qcow2 overlay numbered `number` on each chain and returns the extended chains.
#[instrument(skip_all)]
pub(super) async fn overlays(
    disks: &DiskFiles,
    chains: &DiskChains,
    number: u64,
) -> Result<DiskChains> {
    let (os, workspace) = tokio::try_join!(
        overlay(disks, &chains.os, DiskFiles::os(number)),
        overlay(
            disks,
            &chains.workspace,
            DiskFiles::workspace_overlay(number)
        ),
    )?;

    Ok(DiskChains { os, workspace })
}

/// The backing name stays relative, so a chain resolves inside whichever `disks/` holds it.
async fn overlay(disks: &DiskFiles, chain: &[String], name: String) -> Result<Vec<String>> {
    let backing = chain.last().context("Disk chain is empty")?;
    checked(
        Command::new("qemu-img")
            .args([
                "create",
                "-q",
                "-f",
                "qcow2",
                "-F",
                disk_format(backing),
                "-b",
            ])
            .arg(backing)
            .arg(disks.file(&name)),
    )
    .await
    .with_context(|| format!("Create disk overlay {name}"))?;

    let mut chain = chain.to_vec();
    chain.push(name);

    Ok(chain)
}

/// Atomically switches both drives to their prepared overlays; the previous tops stay frozen.
#[instrument(skip_all)]
pub(super) async fn snapshot(qmp: &Qmp, disks: &DiskFiles, overlays: &DiskChains) -> Result<()> {
    let action = |device: &str, chain: &[String]| -> Result<Value> {
        let file = disks.file(chain.last().context("Disk chain is empty")?);
        let file = file.to_str().context("Disk paths must be UTF-8")?;

        Ok(json!({
            "type": "blockdev-snapshot-sync",
            "data": {
                "device": device,
                "snapshot-file": file,
                "format": "qcow2",
                "mode": "existing",
            },
        }))
    };
    let actions = [
        action(OS_DISK, &overlays.os)?,
        action(WORKSPACE_DISK, &overlays.workspace)?,
    ];
    qmp.execute("transaction", json!({ "actions": actions }))
        .await?;

    Ok(())
}

/// Streams the stopped guest's RAM and device state into the slot; failure cancels the migration.
pub(super) async fn save_memory(qmp: &Qmp, slot: &SlotFiles) -> Result<()> {
    let migrated = migrate(qmp, slot).await;
    if migrated.is_err() {
        cancel_migration(qmp).await?;
    }

    migrated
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

/// Flattens each chain into one file (sparse raw workspace, qcow2 OS), keeping chains already flat.
#[instrument(skip_all)]
pub(super) async fn flatten(
    disks: &DiskFiles,
    chains: &DiskChains,
    number: u64,
) -> Result<DiskChains> {
    let (os, workspace) = tokio::try_join!(
        flat(disks, &chains.os, DiskFiles::os(number)),
        flat(disks, &chains.workspace, DiskFiles::flat_workspace(number)),
    )?;

    Ok(DiskChains { os, workspace })
}

async fn flat(disks: &DiskFiles, chain: &[String], name: String) -> Result<Vec<String>> {
    let top = chain.last().context("Disk chain is empty")?;
    if chain.len() == 1 && disk_format(top) == disk_format(&name) {
        return Ok(chain.to_vec());
    }

    checked(
        Command::new("qemu-img")
            .args(["convert", "-O", disk_format(&name)])
            .arg(disks.file(top))
            .arg(disks.file(&name)),
    )
    .await
    .with_context(|| format!("Flatten disk chain into {name}"))?;

    Ok(vec![name])
}

/// Makes the checkpoint's disk chains, RAM and manifest durable, writing the manifest last.
#[instrument(name = "publish", skip_all)]
pub(super) async fn commit(
    manifest: &Manifest,
    directory: &VmDirectory,
    slot: &SlotFiles,
) -> Result<()> {
    let disks = slot.disks();
    let chains = &manifest.header.disks;
    let files = chains
        .os
        .iter()
        .chain(&chains.workspace)
        .map(|name| disks.file(name))
        .chain([slot.memory()]);
    try_join_all(files.map(sync_file)).await?;
    sync_file(disks.path()).await?;

    tokio::fs::write(slot.manifest(), serde_json::to_vec_pretty(manifest)?).await?;
    sync_file(slot.manifest()).await?;
    sync_file(slot.path()).await?;

    sync_file(directory.path()).await
}

/// Prepares a new runtime writing to fresh overlays on the slot's disks; the slot stays unchanged.
#[instrument(skip_all)]
pub(super) async fn unpack(
    directory: &VmDirectory,
    slot: &SlotFiles,
    attached: bool,
) -> Result<(Manifest, DiskChains)> {
    let mut manifest: Manifest = serde_json::from_slice(
        &tokio::fs::read(slot.manifest())
            .await
            .context("Read checkpoint manifest")?,
    )?;
    ensure!(
        manifest.config.socket_network == attached,
        "Checkpoint network attachment does not match; socket checkpoints require an attachment"
    );
    tokio::fs::create_dir(directory.runtime().path()).await?;
    let disks = directory.disks();
    let number = disks.next_number().await?;
    let chains = overlays(&disks, &manifest.header.disks, number).await?;

    let identity = directory.image().identity();
    if tokio::fs::try_exists(&identity).await? {
        manifest.config.ssh.identity_file = Some(identity);
    }

    Ok((manifest, chains))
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
