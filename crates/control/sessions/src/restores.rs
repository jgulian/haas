use sqlx::query;

use super::Database;

impl Database {
    pub(crate) async fn restore(&self, session: i64) {
        query(
            "WITH unfrozen_session AS (
                 UPDATE sessions SET frozen = FALSE WHERE id = $1
             )
             SELECT pg_notify('free_lease', '')",
        )
        .bind(session)
        .execute(&self.pool)
        .await
        .expect("Postgres is reachable");
    }
}
