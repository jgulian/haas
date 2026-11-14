use std::{
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use sqlx::{Type, postgres::PgListener, query, query_as, query_scalar, types::Json};

use super::Database;
use open_responses::{FunctionTool, ReasoningEffort};

const NOTIFY_FREE_LEASE: &str = "SELECT pg_notify('free_lease', '')";

pub const LEASE_DURATION: Duration = Duration::from_secs(3 * 60);

const TAKEABLE_INSTANCE: &str = "
    SELECT
        instance.id,
        instance.session,
        instance.kind
    FROM instances AS instance
    JOIN sessions AS session ON session.id = instance.session
    JOIN workers AS worker ON worker.id = $1
    WHERE instance.ended_reason IS NULL
        AND (instance.worker IS NULL OR instance.lease_expires_at <= now())
        AND (worker.kind = 'workspace') = (instance.kind = 'workspace')
        AND (NOT session.frozen OR EXISTS (
            SELECT FROM checkpoints
            WHERE checkpoints.session = session.id AND checkpoints.status = 'taking'
        ))
        AND CASE instance.kind
            WHEN 'workspace' THEN
                (instance.config->>'memory_gbs')::BIGINT + (
                    SELECT COALESCE(SUM((held.config->>'memory_gbs')::BIGINT), 0)
                    FROM instances AS held
                    WHERE held.worker = worker.id AND held.id <> instance.id
                ) <= worker.memory_gbs
                AND (instance.config->>'cpus')::BIGINT + (
                    SELECT COALESCE(SUM((held.config->>'cpus')::BIGINT), 0)
                    FROM instances AS held
                    WHERE held.worker = worker.id AND held.id <> instance.id
                ) <= worker.cpus
            WHEN 'agent' THEN (
                SELECT COUNT(*)
                FROM instances AS held
                WHERE held.worker = worker.id AND held.id <> instance.id
            ) < worker.memory_gbs
        END
    ORDER BY instance.id
    LIMIT 1
    FOR UPDATE OF instance SKIP LOCKED";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AgentId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseTarget {
    Workspace(WorkspaceId),
    Agent(AgentId),
}

impl LeaseTarget {
    pub fn instance_id(self) -> i64 {
        match self {
            LeaseTarget::Workspace(WorkspaceId(instance))
            | LeaseTarget::Agent(AgentId(instance)) => instance as i64,
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum EndReason {
    Frozen,
    CouldNotStart(String),
    Faulted(String),
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "instance_kind", rename_all = "lowercase")]
pub enum InstanceKind {
    Workspace,
    Agent,
}

impl InstanceKind {
    pub(crate) fn lease_target(self, instance: i64) -> LeaseTarget {
        match self {
            InstanceKind::Workspace => LeaseTarget::Workspace(WorkspaceId(instance as u64)),
            InstanceKind::Agent => LeaseTarget::Agent(AgentId(instance as u64)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InstanceConfig {
    Workspace {
        memory_gbs: NonZeroU16,
        cpus: NonZeroU16,
        disk_gbs: NonZeroU32,
    },
    Agent,
}

impl InstanceConfig {
    fn kind(&self) -> InstanceKind {
        match self {
            InstanceConfig::Workspace { .. } => InstanceKind::Workspace,
            InstanceConfig::Agent => InstanceKind::Agent,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct SessionMetadata {
    pub harness_model: String,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub context_window: u64,
    pub tools: Vec<FunctionTool>,
    pub model_request_handler: ModelRequestHandler,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRequestHandler {
    Remote { url: String, credentials: String },
}

pub struct TakenLease {
    pub session: i64,
    pub target: LeaseTarget,
    pub fence: i64,
}

impl Database {
    /// Adds a session, already taking its first checkpoint, which each of its instances registers in
    /// once it's booted.
    pub async fn add_session(&self, metadata: &SessionMetadata) -> i64 {
        query_scalar(
            "WITH session AS (
                 INSERT INTO sessions (metadata) VALUES ($1) RETURNING id
             ),
             first_checkpoint AS (
                 INSERT INTO checkpoints (session)
                 SELECT id FROM session
             )
             SELECT id FROM session",
        )
        .bind(Json(metadata))
        .fetch_one(&self.pool)
        .await
        .expect("Postgres is reachable")
    }

    pub async fn add_instance(&self, session: i64, config: &InstanceConfig) -> Option<i64> {
        let mut transaction = self.pool.begin().await.expect("Postgres is reachable");

        let instance = query_scalar(
            "WITH live_workspace AS (
                 SELECT FROM instances
                 WHERE session = $1 AND kind = 'workspace' AND ended_reason IS NULL
                 LIMIT 1
                 FOR SHARE
             )
             INSERT INTO instances (session, kind, config)
             SELECT $1, $2, $3
             WHERE $2 = 'workspace'::instance_kind OR EXISTS (SELECT FROM live_workspace)
             RETURNING id",
        )
        .bind(session)
        .bind(config.kind())
        .bind(Json(config))
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable")?;

        query(NOTIFY_FREE_LEASE)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        transaction.commit().await.expect("Postgres is reachable");

        Some(instance)
    }

    pub async fn take_lease(&self, worker: i64) -> Option<TakenLease> {
        let mut transaction = self.pool.begin().await.expect("Postgres is reachable");

        query("SELECT FROM workers WHERE id = $1 FOR UPDATE")
            .bind(worker)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        let (instance, session, kind): (i64, i64, InstanceKind) = query_as(TAKEABLE_INSTANCE)
            .bind(worker)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable")?;

        let fence = query_scalar(
            "UPDATE instances
             SET worker = $2, fence = fence + 1, lease_expires_at = now() + make_interval(secs => $3)
             WHERE id = $1
             RETURNING fence",
        )
        .bind(instance)
        .bind(worker)
        .bind(LEASE_DURATION.as_secs_f64())
        .fetch_one(&mut *transaction)
        .await
        .expect("Postgres is reachable");

        transaction.commit().await.expect("Postgres is reachable");

        Some(TakenLease {
            session,
            target: kind.lease_target(instance),
            fence,
        })
    }

    /// A listener on `free_lease`, which a commit sends when a lease may have become free to take.
    pub async fn listen_for_free_leases(&self) -> PgListener {
        let mut listener = PgListener::connect_with(&self.pool)
            .await
            .expect("Postgres is reachable");
        listener
            .listen("free_lease")
            .await
            .expect("Postgres is reachable");

        listener
    }

    pub async fn renew_lease(&self, instance: i64, fence: i64) -> bool {
        let renewed = query(
            "UPDATE instances
             SET lease_expires_at = now() + make_interval(secs => $3)
             WHERE id = $1 AND fence = $2",
        )
        .bind(instance)
        .bind(fence)
        .bind(LEASE_DURATION.as_secs_f64())
        .execute(&self.pool)
        .await
        .expect("Postgres is reachable");

        renewed.rows_affected() == 1
    }

    /// Ends `instance`'s lease if `fence` is still its fence. An instance that ends with an error
    /// also abandons its session's taking checkpoint, since its part of it will never come.
    pub async fn end_lease(&self, instance: i64, fence: i64, reason: &EndReason) {
        let ended_reason = match reason {
            EndReason::CouldNotStart(error) | EndReason::Faulted(error) => Some(error.as_str()),
            EndReason::Frozen | EndReason::Lost => None,
        };

        let mut transaction = self.pool.begin().await.expect("Postgres is reachable");

        let session: Option<i64> = query_scalar(
            "UPDATE instances
             SET worker = NULL, lease_expires_at = NULL, ended_reason = $3
             WHERE id = $1 AND fence = $2
             RETURNING session",
        )
        .bind(instance)
        .bind(fence)
        .bind(ended_reason)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable");

        let Some(session) = session else {
            return;
        };

        if ended_reason.is_some() {
            query("DELETE FROM stream_ends WHERE instance = $1")
                .bind(instance)
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");

            query(
                "UPDATE checkpoints SET status = 'abandoned'
                 WHERE session = $1 AND status = 'taking'",
            )
            .bind(session)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");
        }

        query(NOTIFY_FREE_LEASE)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        transaction.commit().await.expect("Postgres is reachable");
    }
}
