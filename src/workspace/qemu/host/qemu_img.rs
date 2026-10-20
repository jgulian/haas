//! `qemu-img` operations on host disk files.
//!
//! Every function fails if `qemu-img` fails or exceeds the host command timeout.
use anyhow::Result;
use std::path::Path;
use tokio::process::Command;

use super::checked;

/// `backing` stays as given, so a relative name resolves beside `file`.
pub(in super::super) async fn create_overlay(
    backing: &str,
    backing_format: &str,
    file: &Path,
) -> Result<()> {
    checked(
        Command::new("qemu-img")
            .args(["create", "-q", "-f", "qcow2", "-F", backing_format, "-b"])
            .arg(backing)
            .arg(file),
    )
    .await
}

pub(in super::super) async fn convert(
    source: &Path,
    source_format: Option<&str>,
    target_format: &str,
    target: &Path,
) -> Result<()> {
    let mut cmd = Command::new("qemu-img");
    cmd.arg("convert");
    if let Some(format) = source_format {
        cmd.args(["-f", format]);
    }

    checked(cmd.args(["-O", target_format]).arg(source).arg(target)).await
}

/// Points the qcow2 overlay `file` at `backing` without reading either: the two must hold the
/// same data. `backing` stays as given, so a relative name resolves beside `file`.
pub(in super::super) async fn rebase(file: &Path, backing: &str) -> Result<()> {
    checked(
        Command::new("qemu-img")
            .args(["rebase", "-u", "-f", "qcow2", "-F", "qcow2", "-b"])
            .arg(backing)
            .arg(file),
    )
    .await
}

pub(in super::super) async fn resize(file: &Path, format: &str, size: &str) -> Result<()> {
    checked(
        Command::new("qemu-img")
            .args(["resize", "-f", format])
            .arg(file)
            .arg(size),
    )
    .await
}
