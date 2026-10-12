//! What every unit's binary shares: the flags naming the database and the file store, the
//! handles they open, and the shutdown signal. The binaries under `src/bin` open both from
//! [`SharedArgs`] and pass each to the units that use it.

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

impl SharedArgs {
    /// Opens the database, applying the schema, and the file store, once per process.
    ///
    /// # Errors
    /// - The database can't be opened, or the file store's directory can't be created.
    pub async fn open(self) -> Result<(Database, Arc<dyn FileStore>)> {
        Ok((
            Database::open(&self.database_url).await?,
            Arc::new(LocalFileStore::open(self.file_store)?),
        ))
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
