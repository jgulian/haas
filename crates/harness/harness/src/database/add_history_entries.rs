use std::mem;

use serde_json::Value;
use sqlx::PgPool;
use sqlx::types::Json;

use super::HistoryEntry;

/// Adds `entries` after `agent`'s entries in `history_entries`, one row per
/// entry in order, and notifies `agent_history_changed` with the agent's
/// session. Each U+0000 in them is stored as U+FFFD, as [`storable`] makes
/// them.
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
    .bind(Json(storable(entries)))
    .execute(pool)
    .await
    .expect("Postgres is reachable");
}

/// `entries` as JSON that `jsonb` can hold. `jsonb` has no way to hold U+0000,
/// which a guest's command output or a model's text can have, so each one in a
/// string or a key becomes U+FFFD.
fn storable(entries: &[HistoryEntry]) -> Value {
    let mut json = serde_json::to_value(entries).expect("History entries serialize to JSON");
    replace_nul(&mut json);

    json
}

/// Replaces each U+0000 in `value`'s strings and keys with U+FFFD.
fn replace_nul(value: &mut Value) {
    match value {
        Value::String(text) => *text = text.replace('\0', "\u{FFFD}"),
        Value::Array(items) => items.iter_mut().for_each(replace_nul),
        Value::Object(fields) => {
            *fields = mem::take(fields)
                .into_iter()
                .map(|(key, mut field)| {
                    replace_nul(&mut field);
                    (key.replace('\0', "\u{FFFD}"), field)
                })
                .collect();
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    use crate::database::{self, HistoryEntry};
    use open_responses::Item;
    use testing::TestDatabase;

    #[tokio::test]
    async fn an_entry_with_a_nul_is_stored_with_a_replacement_character_in_its_place() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        database::create_tables(&pool).await;
        sqlx::raw_sql(
            "CREATE TABLE instances (id BIGINT, session BIGINT);
             INSERT INTO instances VALUES (2, 1);",
        )
        .execute(&pool)
        .await
        .unwrap();
        let output = |text: &str| -> Item {
            serde_json::from_value(serde_json::json!({
                "type": "function_call_output",
                "call_id": "call",
                "output": text,
            }))
            .unwrap()
        };
        let entry = |item| HistoryEntry {
            checkpoint: None,
            committed: false,
            item,
        };

        // Execution
        database::add_history_entries(&pool, 2, &[entry(output("a\0b"))]).await;

        // Checks
        assert_eq!(
            database::session_history(&pool, 1).await,
            [entry(output("a\u{FFFD}b"))]
        );
    }
}
