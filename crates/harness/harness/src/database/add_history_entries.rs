use sqlx::PgPool;
use sqlx::types::Json;

use super::HistoryEntry;

/// Adds `entries` after `agent`'s entries in `history_entries`, one row per
/// entry in order, and notifies `agent_history_changed` with the agent's
/// session.
pub(crate) async fn add_history_entries(pool: &PgPool, agent: i64, entries: &[HistoryEntry]) {
    sqlx::query(
        "WITH agent AS (
             SELECT id, session FROM instances WHERE id = $1
         ), added AS (
             INSERT INTO history_entries (agent, session, entry)
             SELECT agent.id, agent.session, entry.value
             FROM agent, jsonb_array_elements($2) WITH ORDINALITY AS entry
             ORDER BY entry.ordinality
         )
         SELECT pg_notify('agent_history_changed', session::TEXT) FROM agent",
    )
    .bind(agent)
    .bind(Json(entries))
    .execute(pool)
    .await
    .expect("Postgres is reachable");
}
