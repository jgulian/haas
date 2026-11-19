use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::Serialize;
use sqlx::PgPool;

use crate::config::{InstanceConfig, SessionConfig};
use crate::leases;

#[derive(Serialize)]
pub(super) struct CreateSessionResponse {
    session: u64,
}

/// Creates a session with its workspace and one agent, each free for a worker to take. It's a 500
/// when the workspace ends before the agent attaches, which happens when a workspace worker takes
/// it and it can't start.
pub(super) async fn create_session(
    State(pool): State<PgPool>,
    Json(config): Json<SessionConfig>,
) -> Result<Json<CreateSessionResponse>, StatusCode> {
    let session = leases::add_session(&pool).await;
    let workspace = InstanceConfig::Workspace(config.workspace);
    leases::add_instance(&pool, session, &workspace)
        .await
        .expect("A new session always takes its first instance");

    let agent = InstanceConfig::Agent(config.harness);
    let agent = leases::add_instance(&pool, session, &agent).await;
    if agent.is_none() {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    Ok(Json(CreateSessionResponse {
        session: session as u64,
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::{NonZeroU16, NonZeroU32};

    use axum::Json;
    use axum::extract::State;
    use sqlx::PgPool;
    use sqlx::types;

    use super::create_session;
    use crate::config::{
        HarnessConfig, InstanceConfig, ModelRequestHandler, SessionConfig, WorkspaceConfig,
    };
    use crate::leases::InstanceKind;
    use harness_standard::McpServer;
    use testing::TestDatabase;

    #[tokio::test]
    async fn creating_a_session_adds_its_workspace_and_agent() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let config = SessionConfig {
            harness: HarnessConfig {
                model: "open-test-model".into(),
                reasoning_effort: None,
                context_window: 272000,
                mcp_servers: HashMap::from([(
                    "docs".into(),
                    McpServer {
                        url: "http://localhost/mcp".into(),
                        credentials: Some("test".into()),
                    },
                )]),
                model_request_handler: ModelRequestHandler::Remote {
                    url: "http://localhost/v1/responses".into(),
                    credentials: "test".into(),
                },
            },
            workspace: WorkspaceConfig {
                memory_gbs: NonZeroU16::new(4).unwrap(),
                cpus: NonZeroU16::new(2).unwrap(),
                disk_gbs: NonZeroU32::new(8).unwrap(),
            },
        };

        // Execution
        let Json(created) = create_session(State(pool.clone()), Json(config.clone()))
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
                    InstanceConfig::Workspace(config.workspace)
                ),
                (InstanceKind::Agent, InstanceConfig::Agent(config.harness)),
            ]
        );
    }
}
