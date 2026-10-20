//! QMP steps that move a VM's disks and device state into and out of a save. Migration leaves
//! out the guest's RAM, which QEMU maps shared and saves keep as layers.
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::time::{sleep, timeout};
use tracing::instrument;

use super::{
    super::{
        host::{OP_TIMEOUT, poll, shell_path},
        process::qmp::Qmp,
    },
    layout::{DiskChains, DiskFiles, OS_DISK, WORKSPACE_DISK},
};

/// Atomically switches both drives to their prepared overlays; the previous tops stay frozen.
///
/// # Assumptions
/// - CPUs are stopped and `overlays` extend the chains QEMU is writing by one file each.
///
/// # Errors
/// - Paths are not UTF-8, or QMP rejects the transaction.
#[instrument(skip_all)]
pub(super) async fn snapshot(qmp: &Qmp, disks: &DiskFiles, overlays: &DiskChains) -> Result<()> {
    let action = |device: &str, chain: &[String]| -> Result<Value> {
        let file = disks.file(chain.last().expect("disk chains are never empty"));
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

/// Streams the stopped guest's device state, and the RAM QEMU keeps outside the guest's, into
/// the new file `memory`; failure cancels the migration.
///
/// # Errors
/// - QMP or migration failures, or the migration or its writer exceeding the timeout.
///   The migration is cancelled and awaited first, so CPUs may be safely resumed.
pub(super) async fn save_memory(qmp: &Qmp, memory: &Path) -> Result<()> {
    let migrated = migrate(qmp, memory).await;
    if migrated.is_err() {
        cancel_migration(qmp).await?;
    }

    migrated
}

/// Streams saved memory into QEMU started with `-incoming defer`, then resumes it.
///
/// # Errors
/// - QMP failures, QEMU entering an error state, or the load exceeding the timeout.
#[instrument(skip_all)]
pub(super) async fn load(qmp: &Qmp, memory: &Path) -> Result<()> {
    let uri = format!("exec:cat {}", shell_path(memory)?);
    ignore_shared_ram(qmp).await?;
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

#[instrument(skip_all)]
async fn migrate(qmp: &Qmp, memory: &Path) -> Result<()> {
    let done = memory.with_extension("done");
    let uri = format!(
        "exec:cat > {} && touch {}",
        shell_path(memory)?,
        shell_path(&done)?
    );
    ignore_shared_ram(qmp).await?;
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
    .context("migration writer did not finish")?;

    Ok(tokio::fs::remove_file(&done).await?)
}

/// Leaves the RAM QEMU maps shared, the guest's, out of migrations both ways.
///
/// # Errors
/// - QMP fails.
async fn ignore_shared_ram(qmp: &Qmp) -> Result<()> {
    let capability = json!({ "capability": "x-ignore-shared", "state": true });
    qmp.execute(
        "migrate-set-capabilities",
        json!({ "capabilities": [capability] }),
    )
    .await?;

    Ok(())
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
