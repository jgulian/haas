use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use clap::Args;
use haas::{
    database::{Database, SqliteStore},
    workspace::{Accelerator, Qemu, QemuBuilder, SshConfig},
};

#[derive(Args)]
pub(super) struct LocalWorkspaceOptions {
    /// Prepared QEMU image directory.
    #[arg(long, env = "HAAS_QEMU_IMAGE", default_value = ".haas/alpine")]
    qemu_image: PathBuf,

    /// QEMU accelerator (for example kvm or tcg).
    #[arg(long, env = "HAAS_QEMU_ACCELERATOR", value_enum, default_value = "kvm")]
    qemu_accelerator: Accelerator,
}

impl LocalWorkspaceOptions {
    pub(super) fn qemu(&self) -> QemuBuilder {
        let image = &self.qemu_image;
        Qemu::builder(image.join("base.qcow2"))
            .seed(image.join("seed.img"))
            .ssh(SshConfig {
                identity_file: Some(image.join("id_ed25519")),
                ..Default::default()
            })
            .accelerator(self.qemu_accelerator)
    }
}

#[derive(Args)]
pub(super) struct DatabaseOptions {
    /// SQLite file shared by coordinator and worker.
    #[arg(long, env = "HAAS_DATABASE")]
    database: Option<PathBuf>,
}

impl DatabaseOptions {
    pub(super) async fn open(&self, default: Option<PathBuf>) -> Result<Database> {
        let path = self.database.clone().or(default).context(
            "--database is required for the workspace server; use the coordinator's SQLite file",
        )?;
        // Configured paths are used as given, so a typo fails instead of starting an empty database.
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        ensure!(
            parent.is_dir(),
            "Database directory {} does not exist",
            parent.display()
        );

        Ok(Database::new(SqliteStore::open(path).await?))
    }
}
