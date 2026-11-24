use serde::{Deserialize, Serialize};
use sqlx::postgres::PgListener;
use sqlx::{FromRow, PgPool};

use super::SEND_MESSAGE_REQUEST_CHANNEL;
use crate::UserMessage;

/// A message the API recorded for a session's agent, with its request's ID.
#[derive(FromRow, Serialize, Deserialize)]
pub(crate) struct SendMessageRequest {
    pub(crate) id: i64,
    #[sqlx(rename = "request_data", json)]
    pub(crate) message: UserMessage,
}

/// A session's requests, as the API adds them.
pub(crate) struct SendMessageListener {
    listener: PgListener,
    session: i64,
}

impl SendMessageListener {
    /// A listener on the requests of the session `agent` is an instance of.
    pub(crate) async fn new(pool: &PgPool, agent: i64) -> SendMessageListener {
        let session = sqlx::query_scalar("SELECT session FROM instances WHERE id = $1")
            .bind(agent)
            .fetch_one(pool)
            .await
            .expect("Postgres is reachable and a running agent is an instance");
        let mut listener = PgListener::connect_with(pool)
            .await
            .expect("Postgres is reachable");
        listener
            .listen(SEND_MESSAGE_REQUEST_CHANNEL)
            .await
            .expect("Postgres is reachable");

        SendMessageListener { listener, session }
    }

    /// The first request after request `after`, which waits for the API to add
    /// one if there's none yet. It misses none, since it listens before it
    /// reads and [`add_send_message_request`](fn@
    /// super::add_send_message_request) commits a session's requests in the
    /// order of their IDs.
    pub(crate) async fn next_after(&mut self, after: i64) -> SendMessageRequest {
        loop {
            let request =
                first_send_message_request_after(&mut self.listener, self.session, after).await;
            if let Some(request) = request {
                return request;
            }
            wait_for_session_notification(&mut self.listener, self.session).await;
        }
    }
}

/// `session`'s first request after request `after`, if there's one.
async fn first_send_message_request_after(
    listener: &mut PgListener,
    session: i64,
    after: i64,
) -> Option<SendMessageRequest> {
    sqlx::query_as(
        "SELECT id, request_data
         FROM send_message_requests
         WHERE session = $1 AND id > $2
         ORDER BY id
         LIMIT 1",
    )
    .bind(session)
    .bind(after)
    .fetch_optional(listener)
    .await
    .expect("Postgres is reachable")
}

/// Waits until `listener` hears a notification for `session`, or loses its
/// connection along with whatever was sent meanwhile. Either way, the caller
/// reads again, which listens again first.
async fn wait_for_session_notification(listener: &mut PgListener, session: i64) {
    loop {
        let notification = listener.try_recv().await.expect("Postgres is reachable");
        let Some(notification) = notification else {
            return;
        };
        if notification.payload() == session.to_string() {
            return;
        }
    }
}

// TODO: re-enable these tests
// #[cfg(test)]
// mod tests {
//     use sqlx::PgPool;
//
//     use super::SendMessageListener;
//     use crate::UserMessage;
//     use testing::TestDatabase;
//
//     #[tokio::test]
//     async fn a_listener_gives_each_request_after_its_own_in_order() {
//         // Setup
//         let test_database = TestDatabase::create().await;
//         let pool =
// &PgPool::connect_with(test_database.connect_options.clone())             
// .await             .unwrap();
//         sessions::create_tables(pool).await;
//         crate::database::create_tables(pool).await;
//         let session: i64 = sqlx::query_scalar("INSERT INTO sessions DEFAULT
// VALUES RETURNING id")             .fetch_one(pool)
//             .await
//             .unwrap();
//         let before =
//             crate::database::add_send_message_request(pool, session,
// &UserMessage::Interrupt)                 .await
//                 .unwrap();
//         let mut listener = SendMessageListener::new(pool, session,
// before).await;         let steer = UserMessage::Steer {
//             text: "hello".into(),
//         };
//
//         // Execution
//         let (heard, ()) = tokio::join!(
//             async { (listener.next().await, listener.next().await) },
//             async {
//                 crate::database::add_send_message_request(pool, session,
// &steer)                     .await
//                     .unwrap();
//                 crate::database::add_send_message_request(pool, session,
// &UserMessage::Interrupt)                     .await
//                     .unwrap();
//             },
//         );
//
//         // Checks
//         assert_eq!(heard, (steer, UserMessage::Interrupt));
//     }
// }
