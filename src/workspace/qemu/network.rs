//! QEMU network devices and externally owned TAP attachments.

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use tokio::process::Command;

/// Additional externally owned data NIC. Checkpointing is not supported with it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TapConfig {
    pub interface: String,
    pub mac: String,
}

impl TapConfig {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            !self.interface.is_empty()
                && self.interface.len() < 16
                && self
                    .interface
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c)),
            "invalid TAP interface name"
        );
        let mac: Vec<_> = self.mac.split(':').collect();
        ensure!(
            mac.len() == 6
                && mac
                    .iter()
                    .all(|part| part.len() == 2 && u8::from_str_radix(part, 16).is_ok()),
            "invalid TAP MAC address"
        );

        Ok(())
    }
}

pub(super) fn configure(command: &mut Command, ssh_port: u16, tap: Option<&TapConfig>) {
    command.args([
        "-netdev",
        &format!("user,id=net0,hostfwd=tcp:127.0.0.1:{ssh_port}-:22"),
        "-device",
        "virtio-net-pci,netdev=net0",
    ]);

    if let Some(tap) = tap {
        command.args([
            "-netdev",
            &format!(
                "tap,id=data,ifname={},script=no,downscript=no",
                tap.interface
            ),
            "-device",
            &format!("virtio-net-pci,netdev=data,mac={}", tap.mac),
        ]);
    }
}
