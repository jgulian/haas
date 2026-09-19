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
    pub async fn into_config(self) -> anyhow::Result<LocalConfig> {
        use anyhow::Context;
        use haas::workspace::scripted::Scenario;

        // Validate input before opening the database or creating runtime storage.
        let scenario = match std::env::var_os("HAAS_VM_SCENARIO") {
            Some(path) => Some(
                Scenario::load(PathBuf::from(path))
                    .await
                    .context("Load scripted VM scenario")?,
            ),
            None => None,
        };

        Ok(LocalConfig {
            image: self.qemu_image,
            accelerator: self.qemu_accelerator,
            // Test backend selection intentionally remains environment-only.
            scenario,
        })
    }
}

#[derive(Args)]
pub struct DatabaseOptions {
    /// SQLite file shared by coordinator and worker. :memory: is local-process only.
    #[arg(long, env = "HAAS_DATABASE")]
    pub database: Option<PathBuf>,
}

impl DatabaseOptions {
    pub async fn open(
        &self,
        default: Option<PathBuf>,
        separate_processes: bool,
    ) -> anyhow::Result<haas::database::Database> {
        use anyhow::{Context, ensure};
        use haas::database::{Database, SqliteStore};
        use std::sync::Arc;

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

        if name != ":memory:" {
            if let Some(parent) = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
            {
                tokio::fs::create_dir_all(parent).await?;
            }
        }

        Ok(Database::new(Arc::new(SqliteStore::open(path).await?)))
    }
}
