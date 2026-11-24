use sqlx::PgPool;
use sqlx::types::Json;

use super::HistoryEntry;

/// The entries of `session`'s agent from `history_entries`, oldest first, which
/// is empty until its history is first set.
pub(crate) async fn session_history(pool: &PgPool, session: i64) -> Vec<HistoryEntry> {
    let entries: Vec<Json<HistoryEntry>> =
        sqlx::query_scalar("SELECT entry FROM history_entries WHERE session = $1 ORDER BY id")
            .bind(session)
            .fetch_all(pool)
            .await
            .expect("Postgres is reachable");

    entries.into_iter().map(|Json(entry)| entry).collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sqlx::PgPool;

    use crate::database::HistoryEntry;
    use testing::TestDatabase;

    #[tokio::test]
    async fn a_sessions_history_reads_back_one_entry_per_row_in_order() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = 1;
        let entries = [
            json!({
                "checkpoint": 3,
                "committed": true,
                "item": {"type": "function_call", "call_id": "call", "name": "shell", "arguments": "{}"},
            }),
            json!({
                "checkpoint": null,
                "committed": false,
                "item": {"type": "function_call_output", "call_id": "call", "output": "done"},
            }),
        ];
        for entry in &entries {
            sqlx::query("INSERT INTO history_entries (agent, session, entry) VALUES (2, $1, $2)")
                .bind(session)
                .bind(entry)
                .execute(&pool)
                .await
                .unwrap();
        }

        // Execution
        let history = super::session_history(&pool, session).await;

        // Checks
        let expected: Vec<HistoryEntry> = entries
            .into_iter()
            .map(|entry| serde_json::from_value(entry).unwrap())
            .collect();
        assert_eq!(history, expected);
        assert_eq!(history[0].checkpoint, Some(3));
        assert!(!history[1].committed);
    }
}
