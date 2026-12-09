//! Runs haas's services: the HTTP API, a worker that runs instances, or both in
//! one process.

#[cfg(test)]
mod tests;

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use clap::{Args, Parser, Subcommand};
use coordinator::{CoordinatorClient, WorkerConfig};
use file_store::local::LocalFileStore;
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
    /// Where the services keep the files of checkpoints.
    #[command(flatten)]
    file_store: LocalFileStore,
    /// The services this process runs.
    #[command(subcommand)]
    services: Services,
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
    async fn run(self, pool: &PgPool, file_store: Arc<LocalFileStore>) {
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
}

impl ApiConfig {
    /// Serves [`api::router`] on [`ApiConfig::address`], with its state on
    /// `pool` and its files in `file_store`. Once it's listening, it prints
    /// `API listening on <address>` on its own line of stdout, with the
    /// address it's listening on. It never returns, which [`axum::serve`]
    /// guarantees.
    async fn serve(&self, pool: &PgPool, file_store: Arc<LocalFileStore>) {
        let coordinator = CoordinatorClient::new(pool.clone()).await;
        let router = api::router(coordinator, file_store, pool.clone()).await;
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
async fn run_worker(config: WorkerConfig, pool: &PgPool, file_store: Arc<LocalFileStore>) {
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

    arguments
        .services
        .run(&pool, Arc::new(arguments.file_store))
        .await;
}
