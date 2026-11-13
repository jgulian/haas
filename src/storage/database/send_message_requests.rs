use std::collections::VecDeque;

use serde::{Deserialize, Serialize};
use sqlx::{FromRow, postgres::PgListener, query, query_as, query_scalar, types::Json};

use super::Database;

const NOTIFY_SEND_MESSAGE_REQUEST: &str = "SELECT pg_notify('send_message_request', $1)";

/// What a user sends a session's agent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UserMessage {
    /// Joins the running turn, or starts a turn if the agent is idle. With `interrupt`, it ends the
    /// running turn first and starts a new one.
    Steer { text: String, interrupt: bool },
    /// Ends the running turn, and does nothing if the agent is idle.
    Interrupt,
}

/// A message the API recorded for a session's agent.
#[derive(Debug, PartialEq, FromRow)]
pub(crate) struct SendMessageRequest {
    pub(crate) id: i64,
    #[sqlx(rename = "request_data", json)]
    pub(crate) message: UserMessage,
}

/// A session's requests after some request, every one once and in order, as the API adds them.
pub(crate) struct SendMessageListener {
    listener: PgListener,
    session: i64,
    /// The last request read from the database.
    after: i64,
    /// Requests read from the database and not given out yet.
    read: VecDeque<SendMessageRequest>,
}

impl Database {
    /// Records `message` for `session`'s agent, wakes the session's listeners, and answers with the
    /// request's ID, or nothing if there's no such session. A session's requests commit in the
    /// order of their IDs, since each takes the session's lock before it takes its ID.
    pub(crate) async fn add_send_message_request(
        &self,
        session: i64,
        message: &UserMessage,
    ) -> Option<i64> {
        let mut transaction = self.pool.begin().await.expect("Postgres is reachable");

        query("SELECT FROM sessions WHERE id = $1 FOR UPDATE")
            .bind(session)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable")?;

        let request = query_scalar(
            "INSERT INTO send_message_requests (session, request_data)
             VALUES ($1, $2)
             RETURNING id",
        )
        .bind(session)
        .bind(Json(message))
        .fetch_one(&mut *transaction)
        .await
        .expect("Postgres is reachable");

        query(NOTIFY_SEND_MESSAGE_REQUEST)
            .bind(session.to_string())
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        transaction.commit().await.expect("Postgres is reachable");

        Some(request)
    }

    /// A listener on `session`'s requests after request `after`.
    pub(crate) async fn listen_for_send_message_requests(
        &self,
        session: i64,
        after: i64,
    ) -> SendMessageListener {
        let mut listener = PgListener::connect_with(&self.pool)
            .await
            .expect("Postgres is reachable");
        listener
            .listen("send_message_request")
            .await
            .expect("Postgres is reachable");

        SendMessageListener {
            listener,
            session,
            after,
            read: VecDeque::new(),
        }
    }
}

impl SendMessageListener {
    /// The next request, which waits for the API to add one if there's none yet. It misses none,
    /// since it listens before it reads and [`Database::add_send_message_request`] commits a
    /// session's requests in the order of their IDs.
    pub(crate) async fn next(&mut self) -> SendMessageRequest {
        while self.read.is_empty() {
            let read: Vec<SendMessageRequest> = query_as(
                "SELECT id, request_data
                 FROM send_message_requests
                 WHERE session = $1 AND id > $2
                 ORDER BY id",
            )
            .bind(self.session)
            .bind(self.after)
            .fetch_all(&mut self.listener)
            .await
            .expect("Postgres is reachable");

            match read.last() {
                Some(last) => self.after = last.id,
                None => loop {
                    let notification = self
                        .listener
                        .try_recv()
                        .await
                        .expect("Postgres is reachable");
                    // Without a notification the connection was lost along with whatever was
                    // sent meanwhile, so it reads again, which listens again first.
                    let Some(notification) = notification else {
                        break;
                    };
                    if notification.payload() == self.session.to_string() {
                        break;
                    }
                },
            }
            self.read.extend(read);
        }

        self.read.pop_front().expect("A request was read")
    }
}
