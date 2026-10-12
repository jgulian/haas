//! What every unit's binary shares: the flags naming the database and the file store, the
//! handles they open, its tracing, and the shutdown signal. The binaries under `src/bin` set up
//! tracing and open both handles from [`SharedArgs`], and pass each handle to the units that use
//! it.

use std::{
    fs::OpenOptions,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::{
    EnvFilter, Layer, fmt::format::FmtSpan, layer::SubscriberExt, util::SubscriberInitExt,
};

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
    /// Also append the start and end of every HaaS span at info level or above, as JSON lines
    /// with timestamps, to this file. Tests and profiles read it to see what ran and when.
    #[arg(long, env = "HAAS_TRACE_FILE")]
    pub trace_file: Option<PathBuf>,
}

impl SharedArgs {
    /// Installs the process's tracing: log lines on standard output, filtered by `RUST_LOG`,
    /// and with `trace_file`, the span trace. Call it once, before anything traces.
    ///
    /// # Errors
    /// - The trace file can't be opened.
    pub fn init_tracing(&self) -> Result<()> {
        let trace = match &self.trace_file {
            Some(path) => {
                let file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .with_context(|| format!("Open the trace file {}", path.display()))?;
                let layer = tracing_subscriber::fmt::layer()
                    .json()
                    .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
                    .with_writer(Mutex::new(file))
                    .with_filter(EnvFilter::new("haas=info"));
                Some(layer)
            }
            None => None,
        };
        tracing_subscriber::registry()
            .with(tracing_subscriber::fmt::layer().with_filter(EnvFilter::from_default_env()))
            .with(trace)
            .init();

        Ok(())
    }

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
