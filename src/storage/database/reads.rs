use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::{query_as, query_scalar, types::Json};

use super::{
    Database,
    leases::{InstanceConfig, SessionMetadata},
};

pub(crate) struct LeaseState {
    pub(crate) fence: i64,
    pub(crate) taking_checkpoint: Option<i64>,
    pub(crate) frozen: bool,
}

pub(crate) struct RecoveryLine {
    pub(crate) checkpoint: i64,
    pub(crate) resume_at: SystemTime,
}

impl Database {
    pub(crate) async fn lease_state(&self, instance: i64) -> LeaseState {
        let (fence, taking_checkpoint, frozen) = query_as(
            "SELECT instance.fence, checkpoint.id, session.frozen
             FROM instances AS instance
             JOIN sessions AS session ON session.id = instance.session
             LEFT JOIN checkpoints AS checkpoint
                 ON checkpoint.session = session.id AND checkpoint.status = 'taking'
             WHERE instance.id = $1",
        )
        .bind(instance)
        .fetch_one(&self.pool)
        .await
        .expect("Postgres is reachable");

        LeaseState {
            fence,
            taking_checkpoint,
            frozen,
        }
    }

    pub(crate) async fn recovery_line(&self, session: i64) -> Option<RecoveryLine> {
        let (checkpoint, resume_at_micros): (i64, i64) = query_as(
            "SELECT id, (EXTRACT(EPOCH FROM resume_at) * 1000000)::BIGINT
             FROM checkpoints
             WHERE session = $1 AND status = 'committed'
             ORDER BY id DESC
             LIMIT 1",
        )
        .bind(session)
        .fetch_optional(&self.pool)
        .await
        .expect("Postgres is reachable")?;

        Some(RecoveryLine {
            checkpoint,
            resume_at: UNIX_EPOCH + Duration::from_micros(resume_at_micros as u64),
        })
    }

    pub(crate) async fn session_metadata(&self, session: i64) -> SessionMetadata {
        let Json(metadata) = query_scalar("SELECT metadata FROM sessions WHERE id = $1")
            .bind(session)
            .fetch_one(&self.pool)
            .await
            .expect("Postgres is reachable");

        metadata
    }

    pub(crate) async fn instance_config(&self, instance: i64) -> InstanceConfig {
        let Json(config) = query_scalar("SELECT config FROM instances WHERE id = $1")
            .bind(instance)
            .fetch_one(&self.pool)
            .await
            .expect("Postgres is reachable");

        config
    }

    /// The session `instance` belongs to.
    pub(crate) async fn instance_session(&self, instance: i64) -> i64 {
        query_scalar("SELECT session FROM instances WHERE id = $1")
            .bind(instance)
            .fetch_one(&self.pool)
            .await
            .expect("Postgres is reachable")
    }
}
