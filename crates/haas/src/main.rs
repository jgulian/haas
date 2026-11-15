use std::{net::SocketAddr, panic, path::PathBuf};

use clap::{ArgGroup, Parser};
use sqlx::PgPool;
use sqlx::postgres::PgConnectOptions;
use tokio::task::JoinSet;

/// Runs any of haas's services in this process: the API, the harness worker that serves agent
/// leases, and the workspace worker that serves workspace leases.
#[derive(Parser)]
#[command(group(
    ArgGroup::new("services")
        .args(["api", "harness", "workspaces"])
        .required(true)
        .multiple(true)
))] // TODO: honestly, maybe we should put configuration options in structs in control planes and just forward them.
struct Arguments {
    /// The Postgres server that holds every service's tables.
    #[arg(long, env = "HAAS_POSTGRES_URL")]
    postgres_url: PgConnectOptions,
    /// Hosts the API.
    #[arg(long, requires = "api_address")]
    api: bool,
    /// The address the API listens on.
    #[arg(long, requires = "api")]
    api_address: Option<SocketAddr>,
    /// Serves agent leases.
    #[arg(long, requires_all = ["harness_slots", "harness_image"])]
    harness: bool,
    /// How many agents the harness worker runs at once.
    #[arg(long, requires = "harness")]
    harness_slots: Option<u64>,
    /// The directory of the image the harness worker boots agents from.
    #[arg(long, env = "HAAS_HARNESS_IMAGE")]
    harness_image: Option<PathBuf>,
    /// Serves workspace leases.
    #[arg(long, requires_all = ["workspace_memory_gbs", "workspace_cpus", "workspace_image"])]
    workspaces: bool,
    /// The memory, in GB, the workspace worker has for its workspaces.
    #[arg(long, requires = "workspaces")]
    workspace_memory_gbs: Option<u64>,
    /// The CPUs the workspace worker has for its workspaces.
    #[arg(long, requires = "workspaces")]
    workspace_cpus: Option<u64>,
    /// The directory of the image the workspace worker boots workspaces from.
    #[arg(long, env = "HAAS_WORKSPACE_IMAGE")]
    workspace_image: Option<PathBuf>,
}

#[tokio::main]
async fn main() {
    let arguments = Arguments::parse();
    let pool = PgPool::connect_with(arguments.postgres_url)
        .await
        .expect("Postgres is reachable");
    let mut services = JoinSet::new();
    if arguments.api {
        let address = arguments
            .api_address
            .expect("clap requires --api-address with --api");
        services.spawn(haas::serve_api(address, pool.clone()));
    }
    if arguments.harness {
        let slots = arguments
            .harness_slots
            .expect("clap requires --harness-slots with --harness");
        let image = arguments
            .harness_image
            .expect("clap requires --harness-image with --harness");
        services.spawn(haas::serve_harness(slots, image, pool.clone()));
    }
    if arguments.workspaces {
        let memory_gbs = arguments
            .workspace_memory_gbs
            .expect("clap requires --workspace-memory-gbs with --workspaces");
        let cpus = arguments
            .workspace_cpus
            .expect("clap requires --workspace-cpus with --workspaces");
        let image = arguments
            .workspace_image
            .expect("clap requires --workspace-image with --workspaces");
        services.spawn(haas::serve_workspaces(
            memory_gbs,
            cpus,
            image,
            pool.clone(),
        ));
    }

    let ended = services
        .join_next()
        .await
        .expect("clap requires at least one service");
    match ended {
        Ok(()) => unreachable!("A service runs until the process ends"),
        Err(error) => panic::resume_unwind(error.into_panic()),
    }
}
