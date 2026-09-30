//! What every unit's binary shares: the flags naming the database and the file store, the
//! handles they open, and the shutdown signal. Each unit's `run` takes [`Shared`]; the binaries
//! under `src/bin` build it from [`SharedArgs`].

use std::{path::PathBuf, sync::Arc};

use anyhow::Result;
use tokio::signal::unix::{SignalKind, signal};

use crate::{
    database::Database,
    file_store::{FileStore, LocalFileStore},
};

/// Flags every unit needs.
#[derive(Debug, clap::Args)]
pub struct SharedArgs {
    /// `sqlite:<path>?mode=rwc` or `postgres://...`.
    #[arg(long, env = "HAAS_DATABASE_URL")]
    pub database_url: String,
    /// The root directory of the local file store.
    #[arg(long, env = "HAAS_FILE_STORE")]
    pub file_store: PathBuf,
}

/// The database and file store, opened once per process and shared by its units.
#[derive(Clone)]
pub struct Shared {
    pub database: Database,
    pub file_store: Arc<dyn FileStore>,
}

impl SharedArgs {
    /// Opens the database, applying the schema, and the file store.
    ///
    /// # Errors
    /// - The database can't be opened, or the file store's directory can't be created.
    pub async fn open(self) -> Result<Shared> {
        Ok(Shared {
            database: Database::open(&self.database_url).await?,
            file_store: Arc::new(LocalFileStore::open(self.file_store)?),
        })
    }
}

/// Completes on Ctrl-C or SIGTERM.
///
/// # Errors
/// - The signal handlers can't be installed.
pub async fn shutdown_signal() -> Result<()> {
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => {}
    }

    Ok(())
}
