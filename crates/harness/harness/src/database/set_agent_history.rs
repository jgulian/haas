use serde_json::Value;
use sqlx::PgPool;

/// Replaces `agent`'s history in `agent_logs` with `history`, one JSON value per line, and notifies
/// `agent_history_changed` with the agent's session.
pub(crate) async fn set_agent_history(pool: &PgPool, agent: i64, history: &[Value]) {
    let lines: String = history.iter().map(|entry| format!("{entry}\n")).collect();

    sqlx::query(
        "WITH written AS (
             INSERT INTO agent_logs (agent, session, history)
             SELECT id, session, $2 FROM instances WHERE id = $1
             ON CONFLICT (agent) DO UPDATE SET history = EXCLUDED.history
             RETURNING session
         )
         SELECT pg_notify('agent_history_changed', session::TEXT) FROM written",
    )
    .bind(agent)
    .bind(lines)
    .execute(pool)
    .await
    .expect("Postgres is reachable");
}

// TODO: re-enable these tests
// #[cfg(test)]
// mod tests {
//     use std::collections::HashMap;
//     use std::num::{NonZeroU16, NonZeroU32};
//
//     use serde_json::json;
//     use sqlx::PgPool;
//
//     use sessions::config::{HarnessConfig, InstanceConfig, ModelRequestHandler, WorkspaceConfig};
//     use sessions::leases;
//     use testing::TestDatabase;
//
//     #[tokio::test]
//     async fn setting_an_agents_history_replaces_the_last_one() {
//         // Setup
//         let test_database = TestDatabase::create().await;
//         let pool = PgPool::connect_with(test_database.connect_options.clone())
//             .await
//             .unwrap();
//         sessions::create_tables(&pool).await;
//         crate::database::create_tables(&pool).await;
//         let session: i64 = sqlx::query_scalar("INSERT INTO sessions DEFAULT VALUES RETURNING id")
//             .fetch_one(&pool)
//             .await
//             .unwrap();
//         let workspace = InstanceConfig::Workspace(WorkspaceConfig {
//             memory_gbs: NonZeroU16::MIN,
//             cpus: NonZeroU16::MIN,
//             disk_gbs: NonZeroU32::MIN,
//             workspace_path: None,
//         });
//         leases::add_instance(&pool, session, &workspace)
//             .await
//             .unwrap();
//         let agent = leases::add_instance(
//             &pool,
//             session,
//             &InstanceConfig::Agent(HarnessConfig {
//                 model: "open-test-model".into(),
//                 reasoning_effort: None,
//                 context_window: 272000,
//                 mcp_servers: HashMap::new(),
//                 model_request_handler: ModelRequestHandler::Remote {
//                     url: "http://localhost/v1/responses".into(),
//                     credentials: "test".into(),
//                 },
//             }),
//         )
//         .await
//         .unwrap();
//         super::set_agent_history(&pool, agent, &[json!({"turn": 1})]).await;
//
//         // Execution
//         super::set_agent_history(&pool, agent, &[json!({"turn": 1}), json!({"turn": 2})]).await;
//
//         // Checks
//         let logged: Vec<(i64, i64, String)> =
//             sqlx::query_as("SELECT agent, session, history FROM agent_logs")
//                 .fetch_all(&pool)
//                 .await
//                 .unwrap();
//         assert_eq!(
//             logged,
//             [(agent, session, "{\"turn\":1}\n{\"turn\":2}\n".to_string())]
//         );
//     }
// }
