use std::path::PathBuf;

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
    /// SQLite file shared by coordinator and worker. :memory: is local-process only.
    #[arg(long, env = "HAAS_DATABASE")]
    database: Option<PathBuf>,
}

impl DatabaseOptions {
    pub(super) async fn open(
        &self,
        default: Option<PathBuf>,
        separate_processes: bool,
    ) -> Result<Database> {
        let path = self.database.clone().or(default).context(
            "--database is required for the workspace server; use the coordinator's SQLite file",
        )?;
        let name = path.to_string_lossy();
        ensure!(
            !name.is_empty() && !name.starts_with("file:"),
            "Use a SQLite file path, not a temporary database or URI"
        );
        ensure!(
            !separate_processes || name != ":memory:",
            "In-memory databases cannot be shared between coordinator and worker processes"
        );

        if name != ":memory:"
            && let Some(parent) = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
        {
            tokio::fs::create_dir_all(parent).await?;
        }

        Ok(Database::new(SqliteStore::open(path).await?))
    }
}
