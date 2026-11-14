use serde_json::Value;
use sqlx::{query, query_scalar};

use super::Database;

impl Database {
    /// Replaces `agent`'s history in `agent_logs` with `history`, one JSON value per line, and
    /// notifies `agent_history_changed` with the agent's session.
    pub(crate) async fn set_agent_history(&self, agent: i64, history: &[Value]) {
        let lines: String = history.iter().map(|entry| format!("{entry}\n")).collect();

        query(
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
        .execute(&self.pool)
        .await
        .expect("Postgres is reachable");
    }

    /// The history of `session`'s agent from `agent_logs`, oldest first, which is empty until it's
    /// first set.
    pub(crate) async fn session_history(&self, session: i64) -> Vec<Value> {
        let history: Option<String> =
            query_scalar("SELECT history FROM agent_logs WHERE session = $1")
                .bind(session)
                .fetch_optional(&self.pool)
                .await
                .expect("Postgres is reachable");

        history
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).expect("agent_logs holds JSON Lines"))
            .collect()
    }
}
