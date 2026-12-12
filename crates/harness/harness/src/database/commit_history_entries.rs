use sqlx::{PgPool, query};

use super::set_history_end;

/// Marks the entries of the history that ends at `end` that aren't committed
/// yet as committed by `checkpoint`, and makes `end` the end of `session`'s
/// history ([`set_history_end`]), which leaves the session no history when
/// it's `None`. It notifies `agent_history_changed` with the session. A commit
/// marks a history back to its first entry, so an entry's parent is committed
/// whenever it is, and only the entries after the last committed one are
/// walked.
pub(crate) async fn commit_history_entries(
    pool: &PgPool,
    session: i64,
    checkpoint: i64,
    end: Option<i64>,
) {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    query(
        "WITH RECURSIVE uncommitted AS (
             SELECT id, parent FROM history_entries
             WHERE id = $1 AND entry -> 'committed' = 'false'
             UNION ALL
             SELECT entry.id, entry.parent
             FROM history_entries AS entry
             JOIN uncommitted ON entry.id = uncommitted.parent
             WHERE entry.entry -> 'committed' = 'false'
         )
         UPDATE history_entries
         SET entry = entry || jsonb_build_object('checkpoint', $2::BIGINT, 'committed', TRUE)
         WHERE id IN (SELECT id FROM uncommitted)",
    )
    .bind(end)
    .bind(checkpoint)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    set_history_end(&mut transaction, session, end).await;

    query("SELECT pg_notify('agent_history_changed', $1::TEXT)")
        .bind(session)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");
}

#[cfg(test)]
mod tests {
    use std::slice;

    use sqlx::PgPool;

    use crate::database::{self, HistoryEntry};
    use open_responses::Item;
    use testing::TestDatabase;

    #[tokio::test]
    async fn committing_marks_the_entries_up_to_the_checkpoint_s_end_and_ends_the_history_there() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        database::create_tables(&pool).await;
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
        let first = database::add_history_entries(&pool, 1, None, slice::from_ref(&added)).await;
        database::add_history_entries(&pool, 1, first, &[added]).await;

        // Execution
        database::commit_history_entries(&pool, 1, 7, first).await;

        // Checks
        let committed = HistoryEntry {
            checkpoint: Some(7),
            committed: true,
            item,
        };
        assert_eq!(database::session_history(&pool, 1).await, [committed]);
    }
}
