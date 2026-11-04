use sqlx::{Type, query, query_scalar};

use super::{Database, leases::NOTIFY_SESSION_CHANGED};
use crate::coordinator::leasing::CheckpointError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "checkpoint_status", rename_all = "lowercase")]
enum CheckpointStatus {
    Taking,
    Committed,
    Abandoned,
}

impl Database {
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
                         AND instances.last_checkpoint IS NOT NULL
                         AND instances.last_checkpoint <> checkpoints.id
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
