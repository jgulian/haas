//! The shared database the API, harness and workspace services coordinate through: workspaces,
//! threads, each thread's log, and each workspace's ordered queue of work, on Postgres.
//! Start at [`Database`]; writes that need a lease live on [`ThreadLease`] and [`WorkspaceLease`],
//! and what each commit changed is announced through [`Subscription`]s.
//!
//! Known gap: services coordinate by interactive transactions that hold row locks across
//! several round trips while Rust runs between statements. Ordering a workspace's queue, for one, rests on every writer updating
//! the same `workspaces` row. This is a major limit on throughput and on how far the design
//! scales; the intended direction is a message broker that owns delivery and ordering.
//!
//! The tables, generated from `schema.sql` by `scripts/diagrams.py`:
#![cfg_attr(
    all(doc, not(doctest)),
    doc = concat!(
        "```mermaid\n",
        include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/target/diagrams/schema.mmd")),
        "```"
    )
)]

#[cfg(test)]
#[path = "../../tests/support/postgres.rs"]
pub(crate) mod postgres;
mod records;
mod signals;
mod thread_lease;
mod workspace_lease;

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};

use anyhow::{Context, Result};
use serde_json::Value;
use sqlx::{AssertSqlSafe, PgConnection, PgPool, Row, raw_sql, types::Json};
use tracing::instrument;

pub use records::{
    Append, ClientRequest, Consistency, EntryType, EventId, Issuer, Keyed, LogRow, ModelCaller,
    NewEntry, NewThread, PendingRequest, SequenceIndex, Target, ThreadId, ThreadMetadata,
    ThreadRecord, Usage, WorkspaceEvent, WorkspaceId, WorkspaceRecord, WorkspaceState,
};
use signals::Listener;
pub use signals::{Signal, Subscription};
pub use thread_lease::{Commit, ThreadLease};
pub use workspace_lease::WorkspaceLease;

use crate::{
    timing::instant_at,
    workspace::vm::{DeviceConfig, qemu::Recipe},
};

const SCHEMA: &str = include_str!("schema.sql");

/// The advisory lock a process holds while it checks for and applies the schema, so only the
/// first process to open an empty database applies it.
const SCHEMA_LOCK: i64 = 0x6861_6173;

const WORKSPACE_COLUMNS: &str = "id, state, artifact_pointer, setup, device_config, image, \
                                 checkpoint_pointer, model_consistency, \
                                 external_tool_consistency, workspace_consistency";

/// The workspace results the checkpoint doesn't hold, as `uw` (the workspace), `ue` (its
/// workspace event) and `ur` (the result row). Callers append `AND` conditions, including one
/// that fixes `uw`.
const UNCHECKPOINTED: &str = "FROM workspaces uw, workspace_events ue, thread_log ur \
                              WHERE ue.workspace_id = uw.id \
                                AND ue.sequence_index > uw.checkpoint_through \
                                AND ur.thread_id = ue.thread_id \
                                AND ur.responds_to = ue.request_event_id";

/// Selects the results in `thread` that a request with `target` waits for: those the checkpoint
/// doesn't hold, when the workspace's consistency makes model or client requests wait, and
/// always for a subagent request, whose effects on other threads a rollback can't undo. All
/// arguments are SQL expressions; `workspace` is `thread`'s workspace.
///
/// # Assumptions
/// - Every workspace event of a thread is queued in the thread's own workspace, so only that
///   workspace's queue is searched.
fn checkpoint_waits(workspace: &str, thread: &str, target: &str) -> String {
    format!(
        "SELECT 1 {UNCHECKPOINTED} AND uw.id = {workspace} AND ue.thread_id = {thread} \
         AND (({target} = 'model' AND uw.model_consistency) \
           OR ({target} = 'client' AND uw.external_tool_consistency) \
           OR {target} = 'thread')"
    )
}

/// Selects, as `w`, a workspace [`Database::claim_workspace`] may lease at `now`, a SQL
/// expression: unleased or with an expired lease, and with work to do.
fn claimable(now: &str) -> String {
    format!(
        "(w.lease_expiration IS NULL OR w.lease_expiration < {now}) \
         AND (w.lease_owner IS NOT NULL OR w.state IN ('requested', 'dead') \
             OR (w.state = 'ready' AND EXISTS ( \
                 SELECT 1 FROM workspace_events e \
                 WHERE e.workspace_id = w.id AND NOT EXISTS ( \
                     SELECT 1 FROM thread_log r \
                     WHERE r.thread_id = e.thread_id \
                       AND r.responds_to = e.request_event_id))))"
    )
}

const THREAD_COLUMNS: &str = "id, parent_thread_id, workspace_id, harness, state, system_prompt, \
                              available_tools, metadata";

/// A connection pool to the shared database, and the connection listening for its changes.
/// Cloning shares both.
#[derive(Clone)]
pub struct Database {
    pool: PgPool,
    listener: Arc<Listener>,
}

impl Database {
    /// Opens the Postgres database at `url` (`postgres://...`), applies the schema and starts
    /// listening for changes.
    ///
    /// # Errors
    /// - The connection, the schema or the listening fails.
    pub async fn open(url: &str) -> Result<Self> {
        let pool = PgPool::connect(url)
            .await
            .context("Connect to the database")?;
        let mut transaction = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(SCHEMA_LOCK)
            .execute(&mut *transaction)
            .await?;
        // Applying the schema again would replace its triggers, which locks their tables and
        // deadlocks with the writes of processes already running on it.
        let applied: bool = sqlx::query_scalar("SELECT to_regclass('workspaces') IS NOT NULL")
            .fetch_one(&mut *transaction)
            .await?;
        if !applied {
            raw_sql(SCHEMA)
                .execute(&mut *transaction)
                .await
                .context("Apply the database schema")?;
        }
        transaction.commit().await?;
        let listener = Listener::start(&pool)
            .await
            .context("Listen for database changes")?;

        Ok(Self {
            pool,
            listener: Arc::new(listener),
        })
    }

    /// A subscription to every change committed from now on.
    pub fn subscribe(&self) -> Subscription {
        self.listener.subscribe()
    }

    /// Creates a workspace to build. With an `idempotency_key` that an earlier call already
    /// used, it creates nothing and returns that call's workspace.
    pub async fn create_workspace(
        &self,
        artifact_pointer: Option<&str>,
        setup: Option<&str>,
        device_config: &DeviceConfig,
        image: Option<&Recipe>,
        consistency: Consistency,
        idempotency_key: Option<&str>,
    ) -> Result<Keyed<WorkspaceId>> {
        let created = sqlx::query(
            "INSERT INTO workspaces (state, artifact_pointer, setup, device_config, image, \
             model_consistency, external_tool_consistency, workspace_consistency, \
             idempotency_key, vm_usage) \
             VALUES ('requested', $1, $2, $3, $4, $5, $6, $7, $8, $9) \
             ON CONFLICT (idempotency_key) DO NOTHING RETURNING id",
        )
        .bind(artifact_pointer)
        .bind(setup)
        .bind(Json(device_config))
        .bind(image.map(Json))
        .bind(consistency.model)
        .bind(consistency.external_tool)
        .bind(consistency.workspace)
        .bind(idempotency_key)
        .bind(Json(Usage::default()))
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = created {
            return Ok(Keyed::Created(WorkspaceId(row.try_get("id")?)));
        }

        let existing = sqlx::query("SELECT id FROM workspaces WHERE idempotency_key = $1")
            .bind(idempotency_key)
            .fetch_one(&self.pool)
            .await?;

        Ok(Keyed::Existing(WorkspaceId(existing.try_get("id")?)))
    }

    /// What workspace `id`'s VM has used on the host, as its newest answer or save recorded
    /// it, or `None` when there is no such workspace.
    pub async fn workspace_usage(&self, id: WorkspaceId) -> Result<Option<Usage>> {
        let row = sqlx::query("SELECT vm_usage FROM workspaces WHERE id = $1")
            .bind(id.0)
            .fetch_optional(&self.pool)
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };

        Ok(Some(
            row.try_get::<Json<Usage>, _>("vm_usage")
                .expect("vm_usage holds the Usage haas wrote")
                .0,
        ))
    }

    pub async fn workspace(&self, id: WorkspaceId) -> Result<Option<WorkspaceRecord>> {
        sqlx::query(AssertSqlSafe(format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE id = $1"
        )))
        .bind(id.0)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| WorkspaceRecord::from_row(&row))
        .transpose()
    }

    /// Where the workspace service holding `id` listens for its tunnel, or `None` while no
    /// service holds it.
    #[instrument(skip_all)]
    pub async fn workspace_tunnel(&self, id: WorkspaceId) -> Result<Option<SocketAddr>> {
        let row = sqlx::query(
            "SELECT tunnel_address FROM workspaces \
             WHERE id = $1 AND lease_expiration >= $2 AND tunnel_address IS NOT NULL",
        )
        .bind(id.0)
        .bind(Utc::now().timestamp_millis())
        .fetch_optional(&self.pool)
        .await?;

        row.map(|row| {
            Ok(row
                .try_get::<String, _>("tunnel_address")?
                .parse()
                .expect("tunnel_address holds the address haas wrote"))
        })
        .transpose()
    }

    /// Marks the workspace and every thread on it dead, in one transaction; the workspace
    /// service claims it to clean it up. Repeating it succeeds, and a workspace already
    /// deleted stays deleted.
    pub async fn mark_workspace_dead(&self, id: WorkspaceId) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("UPDATE workspaces SET state = 'dead' WHERE id = $1 AND state <> 'deleted'")
            .bind(id.0)
            .execute(&mut *transaction)
            .await?;
        sqlx::query("UPDATE threads SET state = 'dead' WHERE workspace_id = $1")
            .bind(id.0)
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;

        Ok(())
    }

    /// Creates a thread on a workspace that isn't dead, or returns `None` when the workspace is
    /// dead or missing. With an `idempotency_key` that an earlier call already used on the
    /// workspace, it creates nothing and returns that call's thread.
    pub async fn create_thread(
        &self,
        thread: &NewThread,
        idempotency_key: Option<&str>,
    ) -> Result<Option<Keyed<ThreadId>>> {
        let mut transaction = self.pool.begin().await?;
        let alive = sqlx::query(
            "UPDATE workspaces SET state = state \
             WHERE id = $1 AND state IN ('requested', 'ready') RETURNING id",
        )
        .bind(thread.workspace_id.0)
        .fetch_optional(&mut *transaction)
        .await?;
        if alive.is_none() {
            return Ok(None);
        }

        let existing =
            sqlx::query("SELECT id FROM threads WHERE workspace_id = $1 AND idempotency_key = $2")
                .bind(thread.workspace_id.0)
                .bind(idempotency_key)
                .fetch_optional(&mut *transaction)
                .await?;
        if let Some(row) = existing {
            return Ok(Some(Keyed::Existing(ThreadId(row.try_get("id")?))));
        }

        let id = thread.insert(&mut *transaction, 1, idempotency_key).await?;
        transaction.commit().await?;

        Ok(Some(Keyed::Created(id)))
    }

    pub async fn thread(&self, id: ThreadId) -> Result<Option<ThreadRecord>> {
        sqlx::query(AssertSqlSafe(format!(
            "SELECT {THREAD_COLUMNS} FROM threads WHERE id = $1"
        )))
        .bind(id.0)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| ThreadRecord::from_row(&row))
        .transpose()
    }

    /// Marks the thread dead, so it's never claimed again. Repeating it succeeds.
    pub async fn mark_thread_dead(&self, id: ThreadId) -> Result<()> {
        sqlx::query("UPDATE threads SET state = 'dead' WHERE id = $1")
            .bind(id.0)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Appends a response addressed to the thread's harness: a user message or an interrupt
    /// (`responds_to` is `None`), or the result of one of its requests.
    #[instrument(skip_all)]
    pub async fn append_response(
        &self,
        thread: ThreadId,
        responds_to: Option<EventId>,
        data: &Value,
    ) -> Result<Append> {
        let mut connection = self.pool.acquire().await?;

        append(&mut connection, thread, responds_to, data).await
    }

    /// Appends a client's workspace request to `thread`'s log and queues it in the thread's
    /// workspace, in one transaction. The request, and the workspace's answer to it, are a
    /// client's rows, which the thread's harness never sees. The request is taken only while no
    /// harness holds the thread, or while the harness is blocked on one of its client tool
    /// calls, so it never lands between two steps of a running harness; otherwise nothing is
    /// written.
    pub async fn append_client_request(
        &self,
        thread: ThreadId,
        data: &Value,
    ) -> Result<ClientRequest> {
        let row = sqlx::query(
            "WITH thread AS ( \
                 UPDATE threads SET next_event_id = next_event_id + 1 \
                 WHERE id = $1 AND state = 'alive' AND (lease_owner IS NULL OR EXISTS ( \
                     SELECT 1 FROM thread_log q \
                     WHERE q.thread_id = $1 AND q.type = 'request' AND q.target = 'client' \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM thread_log r \
                           WHERE r.thread_id = q.thread_id AND r.responds_to = q.event_id))) \
                 RETURNING workspace_id, next_event_id - 1 AS event_id), \
             queue AS ( \
                 UPDATE workspaces SET next_sequence_index = next_sequence_index + 1 \
                 WHERE id = (SELECT workspace_id FROM thread) \
                 RETURNING next_sequence_index - 1 AS sequence_index), \
             request AS ( \
                 INSERT INTO thread_log (thread_id, event_id, type, target, event_data, issuer) \
                 SELECT $1, event_id, 'request', 'workspace', $2, 'client' FROM thread), \
             queued AS ( \
                 INSERT INTO workspace_events \
                     (workspace_id, sequence_index, thread_id, request_event_id) \
                 SELECT thread.workspace_id, queue.sequence_index, $1, thread.event_id \
                 FROM thread, queue) \
             SELECT (SELECT event_id FROM thread) AS event_id, \
                 EXISTS (SELECT 1 FROM threads WHERE id = $1 AND state = 'alive') AS alive",
        )
        .bind(thread.0)
        .bind(data.to_string())
        .fetch_one(&self.pool)
        .await?;

        Ok(match row.try_get::<Option<i64>, _>("event_id")? {
            Some(event_id) => ClientRequest::Queued(EventId(event_id)),
            None if row.try_get("alive")? => ClientRequest::Busy,
            None => ClientRequest::ThreadNotAlive,
        })
    }

    /// Answers `parent`'s spawn `request` in one transaction: creates `child` with the `forked`
    /// rows copied as they are, adds `prompt` as the next response, then appends `answer(child)`
    /// as the request's response. Nothing is written unless the answer is appended, and the
    /// returned [`Append`] is the answer's.
    ///
    /// # Assumptions
    /// - `forked` is in log order, and the child's `metadata.forked_through` names its last row.
    pub async fn spawn(
        &self,
        parent: ThreadId,
        request: EventId,
        child: &NewThread,
        forked: &[LogRow],
        prompt: &Value,
        answer: impl FnOnce(ThreadId) -> Result<Value>,
    ) -> Result<Append> {
        let mut transaction = self.pool.begin().await?;
        let prompt_id = forked.last().map_or(1, |row| row.event_id.0 + 1);
        let created = child.insert(&mut *transaction, prompt_id + 1, None).await?;
        for row in forked {
            sqlx::query(
                "INSERT INTO thread_log \
                 (thread_id, event_id, type, target, responds_to, event_data, issuer) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(created.0)
            .bind(row.event_id.0)
            .bind(row.entry_type.as_sql())
            .bind(row.target.map(Target::as_sql))
            .bind(row.responds_to.map(|id| id.0))
            .bind(row.data.to_string())
            .bind(row.issuer.as_sql())
            .execute(&mut *transaction)
            .await?;
        }
        sqlx::query(
            "INSERT INTO thread_log (thread_id, event_id, type, event_data) \
             VALUES ($1, $2, 'response', $3)",
        )
        .bind(created.0)
        .bind(prompt_id)
        .bind(prompt.to_string())
        .execute(&mut *transaction)
        .await?;
        let appended = append(&mut transaction, parent, Some(request), &answer(created)?).await?;
        if matches!(appended, Append::Appended(_)) {
            transaction.commit().await?;
        }

        Ok(appended)
    }

    /// Answers `caller`'s `request` in one transaction: appends `message`, if any, to
    /// `target`, then appends `answer` as the request's response, given the message's event ID
    /// when `target` was alive to take it. Nothing is written unless the answer is appended,
    /// and the returned [`Append`] is the answer's.
    pub async fn interact(
        &self,
        caller: ThreadId,
        request: EventId,
        target: ThreadId,
        message: Option<&Value>,
        answer: impl FnOnce(Option<EventId>) -> Result<Value>,
    ) -> Result<Append> {
        let mut transaction = self.pool.begin().await?;
        let written = match message {
            Some(message) => match append(&mut transaction, target, None, message).await? {
                Append::Appended(id) => Some(id),
                _ => None,
            },
            None => None,
        };
        let appended = append(&mut transaction, caller, Some(request), &answer(written)?).await?;
        if matches!(appended, Append::Appended(_)) {
            transaction.commit().await?;
        }

        Ok(appended)
    }

    /// Log rows after `after`, in order.
    pub async fn read_log(
        &self,
        thread: ThreadId,
        after: EventId,
        limit: i64,
    ) -> Result<Vec<LogRow>> {
        sqlx::query(
            "SELECT event_id, type, target, responds_to, event_data, issuer FROM thread_log \
             WHERE thread_id = $1 AND event_id > $2 ORDER BY event_id LIMIT $3",
        )
        .bind(thread.0)
        .bind(after.0)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(LogRow::from_row)
        .collect()
    }

    /// Makes `connection` the one responder for each workspace, replacing any previous one.
    /// Returns `false`, changing nothing, when a workspace is dead or missing.
    pub async fn take_responder(
        &self,
        workspaces: &[WorkspaceId],
        connection: &str,
    ) -> Result<bool> {
        let mut transaction = self.pool.begin().await?;
        for workspace in workspaces {
            let taken = sqlx::query(
                "UPDATE workspaces SET responder = $1 \
                 WHERE id = $2 AND state IN ('requested', 'ready') RETURNING id",
            )
            .bind(connection)
            .bind(workspace.0)
            .fetch_optional(&mut *transaction)
            .await?;
            if taken.is_none() {
                return Ok(false);
            }
        }
        transaction.commit().await?;

        Ok(true)
    }

    /// The workspaces whose responder is still `connection`.
    pub async fn owned_workspaces(&self, connection: &str) -> Result<Vec<WorkspaceId>> {
        sqlx::query("SELECT id FROM workspaces WHERE responder = $1 ORDER BY id")
            .bind(connection)
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(|row| Ok(WorkspaceId(row.try_get("id")?)))
            .collect()
    }

    /// Requests with one of `targets` and no response on alive threads, ordered by thread and
    /// event. With a `connection`, only threads of the workspaces it is the responder for. A
    /// request isn't pending while an earlier result in its thread is one it waits for under
    /// the workspace's consistency, or, for a subagent request, always; it becomes pending once a
    /// checkpoint holds that result.
    ///
    /// # Assumptions
    /// - `targets` is not empty.
    pub async fn pending_requests(
        &self,
        connection: Option<&str>,
        targets: &[Target],
    ) -> Result<Vec<PendingRequest>> {
        let (responder, first) = match connection {
            Some(_) => (
                "JOIN workspaces w ON w.id = t.workspace_id AND w.responder = $1",
                2,
            ),
            None => ("", 1),
        };
        let placeholders = (first..targets.len() + first)
            .map(|index| format!("${index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "SELECT t.workspace_id, t.metadata, l.thread_id, l.event_id, l.target, l.event_data \
             FROM thread_log l \
             JOIN threads t ON t.id = l.thread_id \
             {responder} \
             WHERE t.state = 'alive' AND l.type = 'request' \
               AND l.target IN ({placeholders}) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM thread_log r \
                   WHERE r.thread_id = l.thread_id AND r.responds_to = l.event_id) \
               AND NOT EXISTS ({waits} AND ur.event_id < l.event_id) \
             ORDER BY l.thread_id, l.event_id",
            waits = checkpoint_waits("t.workspace_id", "l.thread_id", "l.target"),
        )));
        if let Some(connection) = connection {
            query = query.bind(connection);
        }
        for target in targets {
            query = query.bind(target.as_sql());
        }

        query
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(PendingRequest::from_row)
            .collect()
    }

    /// Child threads in the order they were created: `parent`'s, or every thread that has a
    /// parent when `parent` is `None`. With `alive_only`, dead children are left out.
    pub async fn children(
        &self,
        parent: Option<ThreadId>,
        alive_only: bool,
    ) -> Result<Vec<ThreadRecord>> {
        let mut filter = match parent {
            Some(_) => "parent_thread_id = $1".to_owned(),
            None => "parent_thread_id IS NOT NULL".to_owned(),
        };
        if alive_only {
            filter.push_str(" AND state = 'alive'");
        }
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "SELECT {THREAD_COLUMNS} FROM threads WHERE {filter} ORDER BY id"
        )));
        if let Some(parent) = parent {
            query = query.bind(parent.0);
        }

        query
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(ThreadRecord::from_row)
            .collect()
    }

    /// Leases a live thread with work for its harness: a response after the harness's last
    /// entry, or a previous holder whose lease expired without releasing it. The harness's
    /// entries are its `request` and `log` rows. A `rollback` row isn't one, so responses on
    /// either side of it that the harness hasn't seen still count as new. A client's rows are
    /// neither the harness's entries nor work for it.
    pub async fn claim_thread(
        &self,
        owner: &str,
        duration: Duration,
    ) -> Result<Option<ThreadLease>> {
        let now = Utc::now().timestamp_millis();
        let row = sqlx::query(AssertSqlSafe(format!(
            "UPDATE threads SET lease_owner = $1, lease_expiration = $2, lease_token = lease_token + 1 \
             WHERE id = ( \
                 SELECT t.id FROM threads t \
                 WHERE t.state = 'alive' \
                   AND (t.lease_expiration IS NULL OR t.lease_expiration < $3) \
                   AND (t.lease_owner IS NOT NULL OR EXISTS ( \
                       SELECT 1 FROM thread_log r \
                       WHERE r.thread_id = t.id AND r.type = 'response' \
                         AND r.issuer = 'harness' \
                         AND r.event_id > ( \
                             SELECT COALESCE(MAX(h.event_id), 0) FROM thread_log h \
                             WHERE h.thread_id = t.id AND h.type IN ('request', 'log') \
                               AND h.issuer = 'harness'))) \
                 ORDER BY t.id LIMIT 1 FOR UPDATE OF t SKIP LOCKED) \
               AND (lease_expiration IS NULL OR lease_expiration < $3) \
             RETURNING {THREAD_COLUMNS}, lease_token"
        )))
        .bind(owner)
        .bind(now + millis(duration))
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let thread = ThreadRecord::from_row(&row)?;
        let consumed = sqlx::query(
            "SELECT COALESCE(MAX(event_id), 0) AS consumed FROM thread_log \
             WHERE thread_id = $1 AND type IN ('request', 'log') AND issuer = 'harness'",
        )
        .bind(thread.id.0)
        .fetch_one(&self.pool)
        .await?;

        Ok(Some(ThreadLease::new(
            self.clone(),
            thread,
            row.try_get("lease_token")?,
            EventId(consumed.try_get("consumed")?),
        )))
    }

    /// When the first thread lease to expire at or after `after` does, or `None` while no
    /// thread is leased. Until then only a commit can give [`Database::claim_thread`] a thread,
    /// if it had none at `after`.
    pub async fn next_thread_lease_expiry(&self, after: DateTime<Utc>) -> Result<Option<Instant>> {
        let row = sqlx::query(
            "SELECT MIN(lease_expiration) AS expiry FROM threads WHERE lease_expiration >= $1",
        )
        .bind(after.timestamp_millis())
        .fetch_one(&self.pool)
        .await?;

        Ok(row
            .try_get::<Option<i64>, _>("expiry")?
            .map(|expiry| instant_at(expiry as u64)))
    }

    /// Leases the first workspace with work that `admits` accepts: one still to build, a ready
    /// one with requests without responses, a dead one still to clean up, or any workspace whose
    /// previous holder's lease expired without releasing it. A deleted workspace is never leased
    /// again. Another caller can lease the chosen workspace first, which returns `None` as when
    /// none is admitted.
    pub async fn claim_workspace(
        &self,
        owner: &str,
        duration: Duration,
        admits: impl Fn(&WorkspaceRecord) -> bool,
    ) -> Result<Option<WorkspaceLease>> {
        let now = Utc::now().timestamp_millis();
        let candidates = sqlx::query(AssertSqlSafe(format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspaces w WHERE {} ORDER BY w.id",
            claimable("$1")
        )))
        .bind(now)
        .fetch_all(&self.pool)
        .await?;
        let mut chosen = None;
        for row in &candidates {
            let workspace = WorkspaceRecord::from_row(row)?;
            if admits(&workspace) {
                chosen = Some(workspace.id);
                break;
            }
        }
        let Some(chosen) = chosen else {
            return Ok(None);
        };

        let row = sqlx::query(AssertSqlSafe(format!(
            "UPDATE workspaces SET lease_owner = $1, lease_expiration = $2, \
                 lease_token = lease_token + 1 \
             WHERE id = (SELECT w.id FROM workspaces w WHERE w.id = $4 AND {}) \
               AND (lease_expiration IS NULL OR lease_expiration < $3) \
             RETURNING {WORKSPACE_COLUMNS}, lease_token",
            claimable("$3")
        )))
        .bind(owner)
        .bind(now + millis(duration))
        .bind(now)
        .bind(chosen.0)
        .fetch_optional(&self.pool)
        .await?;

        row.map(|row| {
            Ok(WorkspaceLease::new(
                self.clone(),
                WorkspaceRecord::from_row(&row)?,
                row.try_get("lease_token")?,
            ))
        })
        .transpose()
    }

    /// When the first workspace lease to expire at or after `after` does, or `None` while no
    /// workspace is leased. Until then only a commit can give [`Database::claim_workspace`] a
    /// workspace, if it had none at `after`.
    pub async fn next_workspace_lease_expiry(
        &self,
        after: DateTime<Utc>,
    ) -> Result<Option<Instant>> {
        let row = sqlx::query(
            "SELECT MIN(lease_expiration) AS expiry FROM workspaces WHERE lease_expiration >= $1",
        )
        .bind(after.timestamp_millis())
        .fetch_one(&self.pool)
        .await?;

        Ok(row
            .try_get::<Option<i64>, _>("expiry")?
            .map(|expiry| instant_at(expiry as u64)))
    }
}

/// Appends a response to `thread`'s log in one statement on `connection`, inside the caller's
/// transaction when it has one. A request a concurrent commit answered or rolled back after
/// this statement's snapshot breaks one of `thread_log`'s named constraints, which fails the
/// statement and reads as [`Append::NotAnswerable`].
async fn append(
    connection: &mut PgConnection,
    thread: ThreadId,
    responds_to: Option<EventId>,
    data: &Value,
) -> Result<Append> {
    let appended = sqlx::query(
        "WITH allocated AS ( \
             UPDATE threads SET next_event_id = next_event_id + 1 \
             WHERE id = $1 AND state = 'alive' AND ($2::BIGINT IS NULL OR EXISTS ( \
                 SELECT 1 FROM thread_log q \
                 WHERE q.thread_id = $1 AND q.event_id = $2 AND q.type = 'request' \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM thread_log r \
                       WHERE r.thread_id = q.thread_id AND r.responds_to = q.event_id))) \
             RETURNING next_event_id - 1 AS event_id), \
         appended AS ( \
             INSERT INTO thread_log (thread_id, event_id, type, responds_to, event_data) \
             SELECT $1, event_id, 'response', $2, $3 FROM allocated \
             RETURNING event_id) \
         SELECT (SELECT event_id FROM appended) AS event_id, \
             EXISTS (SELECT 1 FROM threads WHERE id = $1 AND state = 'alive') AS alive",
    )
    .bind(thread.0)
    .bind(responds_to.map(|id| id.0))
    .bind(data.to_string())
    .fetch_one(connection)
    .await;
    let row = match appended {
        Ok(row) => row,
        Err(sqlx::Error::Database(error))
            if matches!(
                error.constraint(),
                Some("one_response_per_request" | "responds_to_a_logged_event")
            ) =>
        {
            return Ok(Append::NotAnswerable);
        }
        Err(error) => return Err(error).context("Append the response"),
    };

    Ok(match row.try_get::<Option<i64>, _>("event_id")? {
        Some(event_id) => Append::Appended(EventId(event_id)),
        None if row.try_get("alive")? => Append::NotAnswerable,
        None => Append::ThreadNotAlive,
    })
}

fn millis(duration: Duration) -> i64 {
    duration.as_millis() as i64
}
