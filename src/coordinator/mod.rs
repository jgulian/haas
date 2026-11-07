//! How the API, workspaces and agents coordinate, through the database and over direct channels:
//! which workers are registered, who holds each workspace and agent, the messages between them, the
//! signal each commit sends, the coordinated checkpoint, and the workspace clock. The API, the
//! workspace service and the harness reach those tables and channels only through it.
//!
//! Note: Every service uses it the same way. How each fits it into its own loop is left to that
//! service.

pub(crate) mod checkpoint;
pub(crate) mod leasing;
pub(crate) mod registry;
pub(crate) mod transport;

use sqlx::postgres::PgConnectOptions;

use registry::{WorkerHandle, WorkerKind};

use crate::storage::database::{self, Database};

/// What a service holds to reach the coordinator's tables.
pub(crate) struct Coordinator {
    database: Database,
}

impl Coordinator {
    pub(crate) async fn from_env() -> Coordinator {
        Coordinator::connect(database::connect_options_from_env()).await
    }

    pub(crate) async fn connect(connect_options: PgConnectOptions) -> Coordinator {
        let database = Database::connect(connect_options).await;

        Coordinator { database }
    }

    pub(crate) async fn register(&self, kind: WorkerKind) -> WorkerHandle {
        unimplemented!("registering: nothing takes leases for a worker yet");
    }
}
