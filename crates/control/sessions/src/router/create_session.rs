use std::num::{NonZeroU16, NonZeroU32};

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use crate::leases;
use crate::leases::{InstanceConfig, SessionMetadata};

/// The room a new session's workspace needs, and the session's metadata.
#[derive(Deserialize)]
pub(super) struct CreateSessionRequest {
    memory_gbs: NonZeroU16,
    cpus: NonZeroU16,
    disk_gbs: NonZeroU32,
    metadata: SessionMetadata,
}

#[derive(Serialize)]
pub(super) struct CreateSessionResponse {
    session: u64,
}

/// Creates a session with its workspace and one agent, each free for a worker to take. It's a 500
/// when the workspace ends before the agent attaches, which happens when a workspace worker takes
/// it and it can't start.
pub(super) async fn create_session(
    State(pool): State<PgPool>,
    Json(request): Json<CreateSessionRequest>,
) -> Result<Json<CreateSessionResponse>, StatusCode> {
    let session = leases::add_session(&pool, &request.metadata).await;
    let workspace = InstanceConfig::Workspace {
        memory_gbs: request.memory_gbs,
        cpus: request.cpus,
        disk_gbs: request.disk_gbs,
    };
    leases::add_instance(&pool, session, &workspace)
        .await
        .expect("A new session always takes its first instance");

    let agent = leases::add_instance(&pool, session, &InstanceConfig::Agent).await;
    if agent.is_none() {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    Ok(Json(CreateSessionResponse {
        session: session as u64,
    }))
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};

    use axum::Json;
    use axum::extract::State;
    use sqlx::PgPool;
    use sqlx::types;

    use super::{CreateSessionRequest, create_session};
    use crate::leases::{InstanceConfig, InstanceKind, ModelRequestHandler, SessionMetadata};
    use testing::TestDatabase;

    #[tokio::test]
    async fn creating_a_session_adds_its_workspace_and_agent() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;

        // Execution
        let Json(created) = create_session(
            State(pool.clone()),
            Json(CreateSessionRequest {
                memory_gbs: NonZeroU16::new(4).unwrap(),
                cpus: NonZeroU16::new(2).unwrap(),
                disk_gbs: NonZeroU32::new(8).unwrap(),
                metadata: SessionMetadata {
                    harness_model: "open-test-model".into(),
                    reasoning_effort: None,
                    context_window: 272000,
                    tools: Vec::new(),
                    model_request_handler: ModelRequestHandler::Remote {
                        url: "http://localhost/v1/responses".into(),
                        credentials: "test".into(),
                    },
                },
            }),
        )
        .await
        .unwrap();

        // Checks
        let instances: Vec<(InstanceKind, types::Json<InstanceConfig>)> =
            sqlx::query_as("SELECT kind, config FROM instances WHERE session = $1 ORDER BY id")
                .bind(created.session as i64)
                .fetch_all(&pool)
                .await
                .unwrap();
        let instances: Vec<_> = instances
            .into_iter()
            .map(|(kind, types::Json(config))| (kind, config))
            .collect();
        assert_eq!(
            instances,
            vec![
                (
                    InstanceKind::Workspace,
                    InstanceConfig::Workspace {
                        memory_gbs: NonZeroU16::new(4).unwrap(),
                        cpus: NonZeroU16::new(2).unwrap(),
                        disk_gbs: NonZeroU32::new(8).unwrap(),
                    }
                ),
                (InstanceKind::Agent, InstanceConfig::Agent),
            ]
        );
    }
}
