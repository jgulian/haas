use sqlx::PgPool;
use sqlx::postgres::PgListener;

/// A listener on `unused_checkpoint`, which a commit or a restore sends when a
/// checkpoint may no longer be used ([`super::NOTIFY_UNUSED_CHECKPOINT`]).
pub(crate) async fn listen_for_unused_checkpoints(pool: &PgPool) -> PgListener {
    let mut listener = PgListener::connect_with(pool)
        .await
        .expect("Postgres is reachable");
    listener
        .listen("unused_checkpoint")
        .await
        .expect("Postgres is reachable");

    listener
}
