use futures_util::{Stream, StreamExt};
use sqlx::PgPool;
use sqlx::postgres::PgListener;

use super::CheckpointEvent;

pub(crate) async fn listen_for_checkpoint_events(
    pool: &PgPool,
) -> impl Stream<Item = CheckpointEvent> + Unpin + use<> {
    let mut listener = PgListener::connect_with(pool)
        .await
        .expect("Postgres is reachable");
    listener
        .listen("checkpoint")
        .await
        .expect("Postgres is reachable");

    listener.into_stream().map(|notification| {
        let notification = notification.expect("Postgres is reachable");

        serde_json::from_str(notification.payload())
            .expect("A checkpoint notification holds a checkpoint event")
    })
}
