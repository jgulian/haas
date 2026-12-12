use std::mem;

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{PgPool, query, query_scalar};

use super::{HistoryEntry, set_history_end};

/// Adds `entries` to `session`'s history after its entry `after`, or as its
/// first entries when that's `None`, each following the one before it, and
/// makes the last of them the session's end ([`set_history_end`]). Gives that
/// end, which is `after` when `entries` is empty. It notifies
/// `agent_history_changed` with the session. Each U+0000 in the entries is
/// stored as U+FFFD, as [`storable`] makes them.
pub(crate) async fn add_history_entries(
    pool: &PgPool,
    session: i64,
    after: Option<i64>,
    entries: &[HistoryEntry],
) -> Option<i64> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let mut end = after;
    for entry in entries {
        let added = query_scalar(
            "INSERT INTO history_entries (parent, entry) VALUES ($1, $2) RETURNING id",
        )
        .bind(end)
        .bind(Json(storable(entry)))
        .fetch_one(&mut *transaction)
        .await
        .expect("Postgres is reachable");
        end = Some(added);
    }

    set_history_end(&mut transaction, session, end).await;

    query("SELECT pg_notify('agent_history_changed', $1::TEXT)")
        .bind(session)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    end
}

/// `entry` as JSON that `jsonb` can hold. `jsonb` has no way to hold U+0000,
/// which a guest's command output or a model's text can have, so each one in a
/// string or a key becomes U+FFFD.
fn storable(entry: &HistoryEntry) -> Value {
    let mut json = serde_json::to_value(entry).expect("A history entry serializes to JSON");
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
        database::add_history_entries(&pool, 1, None, &[entry(output("a\0b"))]).await;

        // Checks
        assert_eq!(
            database::session_history(&pool, 1).await,
            [entry(output("a\u{FFFD}b"))]
        );
    }
}
