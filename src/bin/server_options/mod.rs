use std::path::PathBuf;

use clap::Args;
use haas::workspace::{local::config::LocalConfig, qemu::Accelerator};

#[derive(Args)]
pub struct LocalWorkspaceOptions {
    /// Prepared QEMU image directory.
    #[arg(long, env = "HAAS_QEMU_IMAGE", default_value = ".haas/alpine")]
    pub qemu_image: PathBuf,

    /// QEMU accelerator (for example kvm or tcg).
    #[arg(long, env = "HAAS_QEMU_ACCELERATOR", value_enum, default_value = "kvm")]
    pub qemu_accelerator: Accelerator,
}

impl LocalWorkspaceOptions {
    pub fn into_config(self) -> LocalConfig {
        LocalConfig {
            image: self.qemu_image,
            accelerator: self.qemu_accelerator,
            // Test backend selection intentionally remains environment-only.
            scenario: std::env::var_os("HAAS_VM_SCENARIO").map(PathBuf::from),
        }
    }
}
