//! Host-side disk files; nothing here touches a running VM.
//!
//! A disk chain is a list of file names in `disks/`, base first. Every chain is
//! non-empty, and every file after the first is a qcow2 overlay backed by the one
//! before it.
//!
//! Growing and flattening the qcow2/raw disk chains of a VM directory.
use anyhow::{Context, Result};
use tracing::instrument;

use super::{
    super::host::qemu_img,
    layout::{DiskChains, DiskFiles, disk_format},
};

/// Creates an empty qcow2 overlay named with `token` and `number` on each chain and returns the
/// extended chains.
///
/// # Assumptions
/// - No disk file named with `token` and `number` exists yet.
///
/// # Errors
/// - `qemu-img` fails or times out.
#[instrument(skip_all)]
pub(super) async fn overlays(
    disks: &DiskFiles,
    chains: &DiskChains,
    token: i64,
    number: u64,
) -> Result<DiskChains> {
    let (os, workspace) = tokio::try_join!(
        overlay(disks, &chains.os, DiskFiles::os(token, number)),
        overlay(
            disks,
            &chains.workspace,
            DiskFiles::workspace_overlay(token, number)
        ),
    )?;

    Ok(DiskChains { os, workspace })
}

/// Flattens each chain into one file (sparse raw workspace, qcow2 OS) named with `token` and
/// `number`, keeping chains already flat.
///
/// # Assumptions
/// - No disk file named with `token` and `number` exists yet, and no running QEMU writes these
///   chains.
///
/// # Errors
/// - `qemu-img` fails or times out.
#[instrument(skip_all)]
pub(super) async fn flatten(
    disks: &DiskFiles,
    chains: &DiskChains,
    token: i64,
    number: u64,
) -> Result<DiskChains> {
    let (os, workspace) = tokio::try_join!(
        flat(disks, &chains.os, DiskFiles::os(token, number)),
        flat(
            disks,
            &chains.workspace,
            DiskFiles::flat_workspace(token, number)
        ),
    )?;

    Ok(DiskChains { os, workspace })
}

/// The backing name stays relative, so a chain resolves inside whichever `disks/` holds it.
async fn overlay(disks: &DiskFiles, chain: &[String], name: String) -> Result<Vec<String>> {
    let backing = chain.last().expect("disk chains are never empty");
    qemu_img::create_overlay(backing, disk_format(backing), &disks.file(&name))
        .await
        .with_context(|| format!("Create disk overlay {name}"))?;

    let mut chain = chain.to_vec();
    chain.push(name);

    Ok(chain)
}

async fn flat(disks: &DiskFiles, chain: &[String], name: String) -> Result<Vec<String>> {
    let top = chain.last().expect("disk chains are never empty");
    if chain.len() == 1 && disk_format(top) == disk_format(&name) {
        return Ok(chain.to_vec());
    }

    qemu_img::convert(
        &disks.file(top),
        None,
        disk_format(&name),
        &disks.file(&name),
    )
    .await
    .with_context(|| format!("Flatten disk chain into {name}"))?;

    Ok(vec![name])
}
