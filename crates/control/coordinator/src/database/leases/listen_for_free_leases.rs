use sqlx::PgPool;
use sqlx::postgres::PgListener;

/// A listener on `free_lease`, which a commit sends when a lease may have
/// become free to take.
pub(crate) async fn listen_for_free_leases(pool: &PgPool) -> PgListener {
    let mut listener = PgListener::connect_with(pool)
        .await
        .expect("Postgres is reachable");
    listener
        .listen("free_lease")
        .await
        .expect("Postgres is reachable");

    listener
}
