use serde_json::Value;
use sqlx::PgPool;

/// The history of `session`'s agent from `agent_logs`, oldest first, which is empty until it's
/// first set.
pub(crate) async fn session_history(pool: &PgPool, session: i64) -> Vec<Value> {
    let history: Option<String> =
        sqlx::query_scalar("SELECT history FROM agent_logs WHERE session = $1")
            .bind(session)
            .fetch_optional(pool)
            .await
            .expect("Postgres is reachable");

    history
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).expect("agent_logs holds JSON Lines"))
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sqlx::PgPool;

    use testing::TestDatabase;

    #[tokio::test]
    async fn a_sessions_history_reads_back_one_value_per_line() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = 1;
        sqlx::query("INSERT INTO agent_logs (agent, session, history) VALUES (2, $1, $2)")
            .bind(session)
            .bind("{\"turn\":1}\n{\"turn\":2}\n")
            .execute(&pool)
            .await
            .unwrap();

        // Execution
        let history = super::session_history(&pool, session).await;

        // Checks
        assert_eq!(history, [json!({"turn": 1}), json!({"turn": 2})]);
    }
}
