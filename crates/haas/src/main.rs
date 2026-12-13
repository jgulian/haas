//! Runs haas's services: the HTTP API, a worker that runs instances, or both in
//! one process.

#[cfg(test)]
mod tests;

use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use aws_config::BehaviorVersion;
use clap::{Args, Parser, Subcommand};
use coordinator::{CoordinatorClient, WorkerConfig};
use file_store::FileStore;
use file_store::local::LocalFileStore;
use file_store::s3::S3FileStore;
use sqlx::PgPool;
use sqlx::postgres::PgConnectOptions;
use tokio::net::TcpListener;
use tracing_subscriber::filter::LevelFilter;

/// Runs haas's services on one Postgres database and one file store.
#[derive(Parser)]
struct Arguments {
    /// The Postgres server that holds every service's tables.
    #[arg(
        long,
        env = "HAAS_POSTGRES_URL",
        value_name = "URL",
        hide_env_values = true
    )]
    postgres_url: PgConnectOptions,
    /// Directory or `s3://bucket[/prefix]` for checkpoints.
    #[arg(long, env = "HAAS_FILE_STORE", value_name = "LOCATION")]
    file_store: StoreLocation,
    /// The services this process runs.
    #[command(subcommand)]
    services: Services,
}

/// The location shared by the API and workers.
#[derive(Clone, Debug, PartialEq, Eq)]
enum StoreLocation {
    Local(PathBuf),
    S3 { bucket: String, prefix: String },
}

impl FromStr for StoreLocation {
    type Err = &'static str;

    fn from_str(location: &str) -> Result<Self, Self::Err> {
        let Some(remote) = location.strip_prefix("s3://") else {
            return Ok(Self::Local(location.into()));
        };
        let (bucket, prefix) = remote.split_once('/').unwrap_or((remote, ""));
        if bucket.is_empty()
            || prefix.starts_with('/')
            || prefix.split('/').any(|part| matches!(part, "." | ".."))
        {
            return Err("Expected s3://bucket with an optional directory prefix");
        }

        Ok(Self::S3 {
            bucket: bucket.to_owned(),
            prefix: prefix.to_owned(),
        })
    }
}

/// Which of haas's services this process runs.
#[derive(Subcommand)]
enum Services {
    /// Serves the HTTP API.
    Api(ApiConfig),
    /// Runs a worker, which takes leases on instances and runs them.
    Worker(WorkerConfig),
    /// Serves the HTTP API and runs a worker, both in this process.
    ApiAndWorker {
        /// How the API is served.
        #[command(flatten)]
        api: ApiConfig,
        /// What the worker offers.
        #[command(flatten)]
        worker: WorkerConfig,
    },
}

impl Services {
    /// Runs these services on `pool`, keeping files in `file_store`. It never
    /// returns, since neither [`ApiConfig::serve`] nor [`run_worker`] does.
    async fn run(self, pool: &PgPool, file_store: Arc<impl FileStore + 'static>) {
        match self {
            Services::Api(api) => api.serve(pool, file_store).await,
            Services::Worker(worker) => run_worker(worker, pool, file_store).await,
            Services::ApiAndWorker { api, worker } => {
                tokio::join!(
                    api.serve(pool, Arc::clone(&file_store)),
                    run_worker(worker, pool, file_store),
                );
            }
        }
    }
}

/// How the HTTP API is served.
#[derive(Args)]
struct ApiConfig {
    /// The address the API listens on. With port 0, it listens on a free port.
    #[arg(id = "api_address", long = "api-address", value_name = "ADDRESS")]
    address: SocketAddr,
    /// The images assigned to new instances.
    #[command(flatten)]
    images: api::VmImages,
}

impl ApiConfig {
    /// Serves [`api::router`] on [`ApiConfig::address`], with its state on
    /// `pool` and its uploads in `file_store`. Once it's listening, it prints
    /// `API listening on <address>` on its own line of stdout, with the
    /// address it's listening on. It never returns, which [`axum::serve`]
    /// guarantees.
    async fn serve(&self, pool: &PgPool, file_store: Arc<impl FileStore + 'static>) {
        let coordinator = CoordinatorClient::new(pool.clone()).await;
        let router = api::router(coordinator, file_store, pool.clone(), self.images.clone()).await;
        let listener = TcpListener::bind(self.address)
            .await
            .expect("The API's address is free");
        let address = listener
            .local_addr()
            .expect("A bound listener has an address");
        println!("API listening on {address}");

        axum::serve(listener, router)
            .await
            .expect("axum::serve never ends");
    }
}

/// Runs a worker with `config` by [`instance::manage`], on `pool` and with its
/// instances' files in `file_store`. It never returns: a worker runs until the
/// process ends, so its end is a panic.
async fn run_worker(
    config: WorkerConfig,
    pool: &PgPool,
    file_store: Arc<impl FileStore + 'static>,
) {
    let ended = instance::manage(pool, file_store, config).await;

    panic!("A worker runs until the process ends, but it ended with {ended:?}");
}

/// Runs the services the command line names, on the Postgres server and file
/// store it names. The warnings and errors the services log go to stderr.
#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_max_level(LevelFilter::WARN)
        .init();
    let arguments = Arguments::parse();
    let pool = PgPool::connect_with(arguments.postgres_url)
        .await
        .expect("Postgres is reachable");

    match arguments.file_store {
        StoreLocation::Local(root) => {
            arguments
                .services
                .run(&pool, Arc::new(LocalFileStore::open(root)))
                .await;
        }
        StoreLocation::S3 { bucket, prefix } => {
            let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
            let store = S3FileStore::open(aws_sdk_s3::Client::new(&config), &bucket, &prefix);
            arguments.services.run(&pool, Arc::new(store)).await;
        }
    }
}
