use sqlx::PgPool;

/// Marks `agent`'s first `length` entries in `history_entries` that aren't
/// committed yet as committed by `checkpoint`, and removes its entries after
/// them, which no checkpoint that the agent runs on from holds. It notifies
/// `agent_history_changed` with the agent's session.
pub(crate) async fn commit_history_entries(
    pool: &PgPool,
    agent: i64,
    checkpoint: i64,
    length: i64,
) {
    sqlx::query(
        "WITH ordered AS (
             SELECT id, row_number() OVER (ORDER BY id) AS position
             FROM history_entries
             WHERE agent = $1
         ), removed AS (
             DELETE FROM history_entries
             WHERE id IN (SELECT id FROM ordered WHERE position > $3)
         ), committed AS (
             UPDATE history_entries
             SET entry = entry || jsonb_build_object('checkpoint', $2::BIGINT, 'committed', TRUE)
             WHERE id IN (SELECT id FROM ordered WHERE position <= $3)
                 AND entry -> 'committed' = 'false'
         )
         SELECT pg_notify('agent_history_changed', session::TEXT) FROM instances WHERE id = $1",
    )
    .bind(agent)
    .bind(checkpoint)
    .bind(length)
    .execute(pool)
    .await
    .expect("Postgres is reachable");
}

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    use crate::database::{self, HistoryEntry};
    use open_responses::Item;
    use testing::TestDatabase;

    #[tokio::test]
    async fn committing_marks_the_entries_added_before_the_checkpoint_and_removes_later_ones() {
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
        let item: Item = serde_json::from_value(serde_json::json!({
            "type": "function_call",
            "call_id": "call",
            "name": "shell",
            "arguments": "{}",
        }))
        .unwrap();
        let added = HistoryEntry {
            checkpoint: None,
            committed: false,
            item: item.clone(),
        };
        database::add_history_entries(&pool, 2, &[added.clone(), added]).await;

        // Execution
        database::commit_history_entries(&pool, 2, 7, 1).await;

        // Checks
        let committed = HistoryEntry {
            checkpoint: Some(7),
            committed: true,
            item,
        };
        assert_eq!(database::session_history(&pool, 1).await, [committed]);
    }
}
