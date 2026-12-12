use sqlx::PgPool;
use sqlx::types::Json;

use super::HistoryEntry;

/// The entries of `session`'s history, oldest first: the path from its end in
/// `history_ends` back to its first entry, which is empty while it has no end.
pub(crate) async fn session_history(pool: &PgPool, session: i64) -> Vec<HistoryEntry> {
    let entries: Vec<Json<HistoryEntry>> = sqlx::query_scalar(
        "WITH RECURSIVE history AS (
             SELECT entry.parent, entry.entry, 1 AS depth
             FROM history_ends AS history_end
             JOIN history_entries AS entry ON entry.id = history_end.entry
             WHERE history_end.session = $1
             UNION ALL
             SELECT entry.parent, entry.entry, history.depth + 1
             FROM history_entries AS entry
             JOIN history ON entry.id = history.parent
         )
         SELECT entry FROM history ORDER BY depth DESC",
    )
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
        let mut end: Option<i64> = None;
        for entry in &entries {
            let added = sqlx::query_scalar(
                "INSERT INTO history_entries (parent, entry) VALUES ($1, $2) RETURNING id",
            )
            .bind(end)
            .bind(entry)
            .fetch_one(&pool)
            .await
            .unwrap();
            end = Some(added);
        }
        sqlx::query("INSERT INTO history_ends (session, entry) VALUES ($1, $2)")
            .bind(session)
            .bind(end)
            .execute(&pool)
            .await
            .unwrap();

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
