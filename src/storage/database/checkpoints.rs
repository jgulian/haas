use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::{Type, postgres::PgListener, query, query_as, query_scalar};

use super::{Database, leases::NOTIFY_SESSION_CHANGED, wait_for_session_notification};
use crate::coordinator::leasing::CheckpointError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "checkpoint_status", rename_all = "lowercase")]
enum CheckpointStatus {
    Taking,
    Committed,
    Abandoned,
}

/// A listener on one session's changes, such as its checkpoints committing or being abandoned.
pub(crate) struct SessionListener {
    listener: PgListener,
    session: i64,
}

impl Database {
    /// A listener on `session`'s changes.
    pub(crate) async fn listen_for_session_changes(&self, session: i64) -> SessionListener {
        let mut listener = PgListener::connect_with(&self.pool)
            .await
            .expect("Postgres is reachable");
        listener
            .listen("session_changed")
            .await
            .expect("Postgres is reachable");

        SessionListener { listener, session }
    }

    pub(crate) async fn request_checkpoint(
        &self,
        session: i64,
        frozen: bool,
        file_store_base_location: &str,
    ) {
        query(
            "WITH frozen_session AS (
                 UPDATE sessions SET frozen = TRUE WHERE id = $1 AND $2
             ),
             requested_checkpoint AS (
                 INSERT INTO checkpoints (session, file_store_base_location)
                 VALUES ($1, $3)
                 ON CONFLICT (session) WHERE status = 'taking' DO NOTHING
             )
             SELECT pg_notify('session_changed', $1::TEXT)",
        )
        .bind(session)
        .bind(frozen)
        .bind(file_store_base_location)
        .execute(&self.pool)
        .await
        .expect("Postgres is reachable");
    }

    /// Records that `instance`, under the lease `fence`, has its part of `checkpoint`. The checkpoint
    /// commits once every live instance in its session has registered in it.
    pub(crate) async fn register_checkpoint(
        &self,
        instance: i64,
        fence: i64,
        checkpoint: i64,
    ) -> Result<(), CheckpointError> {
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

        let committed_session: Option<i64> = query_scalar(
            "UPDATE checkpoints
             SET status = 'committed', resume_at = now()
             WHERE id = $1
                 AND status = 'taking'
                 AND NOT EXISTS (
                     SELECT FROM instances
                     WHERE instances.session = checkpoints.session
                         AND instances.ended_reason IS NULL
                         AND instances.last_checkpoint IS DISTINCT FROM checkpoints.id
                 )
             RETURNING session",
        )
        .bind(checkpoint)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable");

        if let Some(session) = committed_session {
            query(NOTIFY_SESSION_CHANGED)
                .bind(session.to_string())
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");
        }

        transaction.commit().await.expect("Postgres is reachable");

        Ok(())
    }
}

impl SessionListener {
    /// Waits until `checkpoint` commits or is abandoned. Once it commits, it answers with when the
    /// session resumes from it, or with nothing if the session froze at it. It misses neither,
    /// since it listens before it reads.
    pub(crate) async fn checkpoint_outcome(
        &mut self,
        checkpoint: i64,
    ) -> Result<Option<SystemTime>, CheckpointError> {
        loop {
            let (status, resume_at_micros, frozen): (CheckpointStatus, Option<i64>, bool) =
                query_as(
                    "SELECT
                         checkpoint.status,
                         (EXTRACT(EPOCH FROM checkpoint.resume_at) * 1000000)::BIGINT,
                         session.frozen
                     FROM checkpoints AS checkpoint
                     JOIN sessions AS session ON session.id = checkpoint.session
                     WHERE checkpoint.id = $1",
                )
                .bind(checkpoint)
                .fetch_one(&mut self.listener)
                .await
                .expect("Postgres is reachable");

            match status {
                CheckpointStatus::Taking => {
                    wait_for_session_notification(&mut self.listener, self.session).await
                }
                CheckpointStatus::Committed => {
                    let resume_at_micros =
                        resume_at_micros.expect("A committed checkpoint has its resume time");
                    let resume_at = UNIX_EPOCH + Duration::from_micros(resume_at_micros as u64);

                    return Ok((!frozen).then_some(resume_at));
                }
                CheckpointStatus::Abandoned => return Err(CheckpointError::Abandoned),
            }
        }
    }
}
