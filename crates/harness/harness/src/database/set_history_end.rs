use sqlx::{PgConnection, query};

/// Makes `end` the last entry of `session`'s history, or leaves the session
/// with no history when it's `None`.
pub(super) async fn set_history_end(connection: &mut PgConnection, session: i64, end: Option<i64>) {
    match end {
        Some(end) => query(
            "INSERT INTO history_ends (session, entry) VALUES ($1, $2)
             ON CONFLICT (session) DO UPDATE SET entry = EXCLUDED.entry",
        )
        .bind(session)
        .bind(end),
        None => query("DELETE FROM history_ends WHERE session = $1").bind(session),
    }
    .execute(connection)
    .await
    .expect("Postgres is reachable");
}
