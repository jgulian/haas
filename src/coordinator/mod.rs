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

use std::{env, str::FromStr};

use sqlx::postgres::PgConnectOptions;

use registry::{WorkerHandle, WorkerKind};

use crate::storage::database::{Database, leases::InstanceKind};

/// An agent takes one of a harness worker's slots, which [`Database::register_worker`] stores as
/// both its memory and its CPUs.
const AGENT_SLOTS: u64 = 1;

/// An instance to attach to a session, with the room it needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Instance {
    Workspace { memory_gbs: u64, cpus: u64 },
    Agent,
}

/// What a service holds to reach the coordinator's tables.
pub(crate) struct Coordinator {
    database: Database,
}

impl Coordinator {
    pub(crate) async fn from_env() -> Coordinator {
        let url =
            env::var("HAAS_POSTGRES_URL").expect("HAAS_POSTGRES_URL names the Postgres server");
        let connect_options =
            PgConnectOptions::from_str(&url).expect("HAAS_POSTGRES_URL is a Postgres URL");

        Coordinator::connect(connect_options).await
    }

    pub(crate) async fn connect(connect_options: PgConnectOptions) -> Coordinator {
        let database = Database::connect(connect_options).await;

        Coordinator { database }
    }

    pub(crate) async fn register(&self, kind: WorkerKind) -> WorkerHandle {
        unimplemented!("registering: nothing takes leases for a worker yet");
    }

    /// Attaches an instance to `session`, or to a new session when it's `None`, free for a worker
    /// to take, and returns the session it attached to. It's `None` when `session` has no workspace
    /// that hasn't ended, which [`Database::add_instance`] checks.
    pub(crate) async fn attach_instance(
        &self,
        session: Option<u64>,
        instance: Instance,
    ) -> Option<u64> {
        let (kind, memory_gbs, cpus) = match instance {
            Instance::Workspace { memory_gbs, cpus } => (InstanceKind::Workspace, memory_gbs, cpus),
            Instance::Agent => (InstanceKind::Agent, AGENT_SLOTS, AGENT_SLOTS),
        };

        let added = self
            .database
            .add_instance(
                session.map(|session| session as i64),
                kind,
                memory_gbs,
                cpus,
            )
            .await?;

        Some(added.session as u64)
    }
}
