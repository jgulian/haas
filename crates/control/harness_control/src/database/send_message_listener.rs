use std::collections::VecDeque;

use sqlx::postgres::PgListener;
use sqlx::{FromRow, PgPool};

use super::SEND_MESSAGE_REQUEST_CHANNEL;
use harness_standard::UserMessage;

/// A message the API recorded for a session's agent.
#[derive(FromRow)]
struct SendMessageRequest {
    id: i64,
    #[sqlx(rename = "request_data", json)]
    message: UserMessage,
}

/// A session's requests after some request, every one once and in order, as the API adds them.
pub(crate) struct SendMessageListener {
    listener: PgListener,
    session: i64,
    /// The last request given out.
    after: i64,
    /// Requests read from the database and not given out yet.
    read: VecDeque<SendMessageRequest>,
}

impl SendMessageListener {
    /// A listener on `session`'s requests after request `after`.
    pub(crate) async fn new(pool: &PgPool, session: i64, after: i64) -> SendMessageListener {
        let mut listener = PgListener::connect_with(pool)
            .await
            .expect("Postgres is reachable");
        listener
            .listen(SEND_MESSAGE_REQUEST_CHANNEL)
            .await
            .expect("Postgres is reachable");

        SendMessageListener {
            listener,
            session,
            after,
            read: VecDeque::new(),
        }
    }

    /// The next request's message, which waits for the API to add one if there's none yet. It
    /// misses none, since it listens before it reads and
    /// [`add_send_message_request`](fn@super::add_send_message_request) commits a session's
    /// requests in the order of their IDs.
    pub(crate) async fn next(&mut self) -> UserMessage {
        while self.read.is_empty() {
            let read =
                send_message_requests_after(&mut self.listener, self.session, self.after).await;

            if read.is_empty() {
                wait_for_session_notification(&mut self.listener, self.session).await;
            }
            self.read.extend(read);
        }

        let request = self.read.pop_front().expect("A request was read");
        self.after = request.id;

        request.message
    }

    pub(crate) fn last_given(&self) -> i64 {
        self.after
    }
}

/// `session`'s requests after request `after`, oldest first.
async fn send_message_requests_after(
    listener: &mut PgListener,
    session: i64,
    after: i64,
) -> Vec<SendMessageRequest> {
    sqlx::query_as(
        "SELECT id, request_data
         FROM send_message_requests
         WHERE session = $1 AND id > $2
         ORDER BY id",
    )
    .bind(session)
    .bind(after)
    .fetch_all(listener)
    .await
    .expect("Postgres is reachable")
}

/// Waits until `listener` hears a notification for `session`, or loses its connection along with
/// whatever was sent meanwhile. Either way, the caller reads again, which listens again first.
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

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    use super::SendMessageListener;
    use harness_standard::UserMessage;
    use testing::TestDatabase;

    #[tokio::test]
    async fn a_listener_gives_each_request_after_its_own_in_order() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = &PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        sessions::create_tables(pool).await;
        crate::database::create_tables(pool).await;
        let session: i64 = sqlx::query_scalar(
            r#"INSERT INTO sessions (metadata) VALUES ('{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#,
        )
        .fetch_one(pool)
        .await
        .unwrap();
        let before =
            crate::database::add_send_message_request(pool, session, &UserMessage::Interrupt)
                .await
                .unwrap();
        let mut listener = SendMessageListener::new(pool, session, before).await;
        let steer = UserMessage::Steer {
            text: "hello".into(),
            interrupt: true,
        };

        // Execution
        let (heard, ()) = tokio::join!(
            async { (listener.next().await, listener.next().await) },
            async {
                crate::database::add_send_message_request(pool, session, &steer)
                    .await
                    .unwrap();
                crate::database::add_send_message_request(pool, session, &UserMessage::Interrupt)
                    .await
                    .unwrap();
            },
        );

        // Checks
        assert_eq!(heard, (steer, UserMessage::Interrupt));
    }
}
