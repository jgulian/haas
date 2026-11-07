use std::sync::Arc;

use axum::{Json, extract::State, http::StatusCode};
use serde::{Deserialize, Serialize};

use crate::storage::database::{Database, leases::InstanceKind};

/// An agent takes one of a harness worker's slots, which [`Database::register_worker`] stores as
/// both its memory and its CPUs.
const AGENT_SLOTS: u64 = 1;

/// The room a new session's workspace needs. They're `u32` so any room a request sends fits in the
/// database's `BIGINT` columns.
#[derive(Deserialize)]
pub(super) struct CreateSessionRequest {
    memory_gbs: u32,
    cpus: u32,
}

#[derive(Serialize)]
pub(super) struct CreateSessionResponse {
    session: u64,
}

/// Creates a session with its workspace and one agent, each free for a worker to take. It's a 500
/// when the workspace ends before the agent attaches, which happens when a workspace worker takes
/// it and it can't start.
pub(super) async fn create_session(
    State(database): State<Arc<Database>>,
    Json(request): Json<CreateSessionRequest>,
) -> Result<Json<CreateSessionResponse>, StatusCode> {
    let workspace = database
        .add_instance(
            None,
            InstanceKind::Workspace,
            request.memory_gbs.into(),
            request.cpus.into(),
        )
        .await
        .expect("A new session always takes its first instance");

    let agent = database
        .add_instance(
            Some(workspace.session),
            InstanceKind::Agent,
            AGENT_SLOTS,
            AGENT_SLOTS,
        )
        .await;
    if agent.is_none() {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    Ok(Json(CreateSessionResponse {
        session: workspace.session as u64,
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::{Json, extract::State};
    use sqlx::{PgPool, query_as};

    use super::{CreateSessionRequest, create_session};
    use crate::{
        storage::database::{Database, leases::InstanceKind},
        testing::TestDatabase,
    };

    #[tokio::test]
    async fn creating_a_session_adds_its_workspace_and_agent() {
        // Setup
        let test_database = TestDatabase::create().await;
        let database = Arc::new(Database::connect(test_database.connect_options.clone()).await);
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();

        // Execution
        let Json(created) = create_session(
            State(database),
            Json(CreateSessionRequest {
                memory_gbs: 4,
                cpus: 2,
            }),
        )
        .await
        .unwrap();

        // Checks
        let instances: Vec<(InstanceKind, i64, i64)> =
            query_as("SELECT kind, memory_gbs, cpus FROM instances WHERE session = $1 ORDER BY id")
                .bind(created.session as i64)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            instances,
            vec![(InstanceKind::Workspace, 4, 2), (InstanceKind::Agent, 1, 1)]
        );
    }
}
