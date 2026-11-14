use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::{Stream, StreamExt};
use serde::Deserialize;
use sqlx::{Type, postgres::PgListener, query, query_scalar};

use super::Database;

#[derive(Debug, PartialEq)]
pub enum CheckpointError {
    LeaseLost,
    Abandoned,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub enum CheckpointEvent {
    Requested {
        session: i64,
        checkpoint: i64,
        frozen: bool,
        file_store_base_location: String,
    },
    Committed {
        session: i64,
        checkpoint: i64,
        frozen: bool,
        resume_at: SystemTime,
    },
}

impl CheckpointEvent {
    pub fn session(&self) -> i64 {
        match self {
            CheckpointEvent::Requested { session, .. }
            | CheckpointEvent::Committed { session, .. } => *session,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "checkpoint_status", rename_all = "lowercase")]
enum CheckpointStatus {
    Taking,
    Committed,
    Abandoned,
}

impl Database {
    pub async fn request_checkpoint(&self, session: i64, frozen: bool) {
        query(
            "WITH frozen_session AS (
                 UPDATE sessions SET frozen = TRUE WHERE id = $1 AND $2
             ),
             requested_checkpoint AS (
                 INSERT INTO checkpoints (session)
                 VALUES ($1)
                 ON CONFLICT (session) WHERE status = 'taking' DO NOTHING
                 RETURNING id, file_store_base_location
             )
             SELECT pg_notify(
                 'checkpoint',
                 json_build_object(
                     'Requested',
                     json_build_object(
                         'session', $1::BIGINT,
                         'checkpoint', id,
                         'frozen', $2::BOOLEAN,
                         'file_store_base_location', file_store_base_location
                     )
                 )::TEXT
             )
             FROM requested_checkpoint",
        )
        .bind(session)
        .bind(frozen)
        .execute(&self.pool)
        .await
        .expect("Postgres is reachable");
    }

    /// Records that `instance`, under the lease `fence`, has its part of `checkpoint`. The checkpoint
    /// commits once every live instance in its session has registered in it.
    pub async fn register_checkpoint(
        &self,
        instance: i64,
        fence: i64,
        checkpoint: i64,
        paused_at: SystemTime,
    ) -> Result<(), CheckpointError> {
        let paused_at_micros = paused_at
            .duration_since(UNIX_EPOCH)
            .expect("A participant pauses after the Unix epoch")
            .as_micros() as i64;

        let mut transaction = self.pool.begin().await.expect("Postgres is reachable");

        let current_fence: i64 =
            query_scalar("SELECT fence FROM instances WHERE id = $1 FOR UPDATE")
                .bind(instance)
                .fetch_one(&mut *transaction)
                .await
                .expect("Postgres is reachable");

        if current_fence != fence {
            return Err(CheckpointError::LeaseLost);
        }

        let status: CheckpointStatus =
            query_scalar("SELECT status FROM checkpoints WHERE id = $1 FOR UPDATE")
                .bind(checkpoint)
                .fetch_one(&mut *transaction)
                .await
                .expect("Postgres is reachable");

        if status == CheckpointStatus::Abandoned {
            return Err(CheckpointError::Abandoned);
        }

        query("UPDATE instances SET last_checkpoint = $2 WHERE id = $1")
            .bind(instance)
            .bind(checkpoint)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        query(
            "UPDATE checkpoints
             SET resume_at = GREATEST(
                 resume_at,
                 'epoch'::TIMESTAMPTZ + $2::BIGINT * INTERVAL '1 microsecond'
             )
             WHERE id = $1",
        )
        .bind(checkpoint)
        .bind(paused_at_micros)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

        query(
            "WITH committed_checkpoint AS (
                 UPDATE checkpoints
                 SET status = 'committed'
                 WHERE id = $1
                     AND status = 'taking'
                     AND NOT EXISTS (
                         SELECT FROM instances
                         WHERE instances.session = checkpoints.session
                             AND instances.ended_reason IS NULL
                             AND instances.last_checkpoint IS DISTINCT FROM checkpoints.id
                     )
                 RETURNING session, resume_at
             )
             SELECT pg_notify(
                 'checkpoint',
                 json_build_object(
                     'Committed',
                     json_build_object(
                         'session', sessions.id,
                         'checkpoint', $1::BIGINT,
                         'frozen', sessions.frozen,
                         'resume_at', json_build_object(
                             'secs_since_epoch', floor(EXTRACT(EPOCH FROM resume_at))::BIGINT,
                             'nanos_since_epoch',
                                 (EXTRACT(EPOCH FROM resume_at) % 1 * 1000000000)::BIGINT
                         )
                     )
                 )::TEXT
             )
             FROM committed_checkpoint
             JOIN sessions ON sessions.id = committed_checkpoint.session",
        )
        .bind(checkpoint)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

        transaction.commit().await.expect("Postgres is reachable");

        Ok(())
    }

    pub async fn listen_for_checkpoint_events(
        &self,
    ) -> impl Stream<Item = CheckpointEvent> + Unpin + use<> {
        let mut listener = PgListener::connect_with(&self.pool)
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
}
