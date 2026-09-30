//! The shared database the API, harness and workspace services coordinate through: workspaces,
//! threads, each thread's log, and each workspace's ordered queue of work. It runs on a SQLite
//! file or Postgres through sqlx's `Any` driver, so every query is written once.
//! Start at [`Database`]; writes that need a lease live on [`ThreadLease`] and [`WorkspaceLease`].

mod records;
mod thread_lease;
mod workspace_lease;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use sqlx::{
    AnyPool, AssertSqlSafe, Row,
    any::{AnyPoolOptions, install_default_drivers},
    raw_sql,
};

pub use records::{
    Append, Consistency, EntryType, EventId, Keyed, LogRow, NewEntry, NewThread, PendingRequest,
    Target, ThreadId, ThreadRecord, WorkspaceEvent, WorkspaceId, WorkspaceRecord, WorkspaceState,
};
pub use thread_lease::{Commit, ThreadLease};
pub use workspace_lease::WorkspaceLease;

const SCHEMA: &str = include_str!("schema.sql");

const WORKSPACE_COLUMNS: &str = "id, state, artifact_pointer, checkpoint_pointer, \
                                 model_consistency, external_tool_consistency, \
                                 workspace_consistency";

const THREAD_COLUMNS: &str = "id, parent_thread_id, workspace_id, harness, state, system_prompt, \
                              available_tools";

/// A connection pool to the shared database. Cloning shares the pool.
#[derive(Clone)]
pub struct Database {
    pool: AnyPool,
}

impl Database {
    /// Opens a SQLite file (`sqlite:<path>`, add `?mode=rwc` to create it) or a Postgres
    /// database (`postgres://...`), and applies the schema.
    ///
    /// # Errors
    /// - The URL names another database or an in-memory SQLite database.
    /// - The connection or the schema fails.
    pub async fn open(url: &str) -> Result<Self> {
        let sqlite = url.starts_with("sqlite:");
        let identity = if sqlite {
            ensure!(
                !url.contains(":memory:") && !url.contains("mode=memory"),
                "Use a SQLite file, not an in-memory database"
            );
            "INTEGER PRIMARY KEY AUTOINCREMENT"
        } else if url.starts_with("postgres:") || url.starts_with("postgresql:") {
            "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY"
        } else {
            bail!("Unsupported database URL; use sqlite: or postgres:");
        };

        install_default_drivers();
        let pool = AnyPoolOptions::new()
            .connect(url)
            .await
            .context("Connect to the database")?;
        if sqlite {
            // Worker processes share the file; WAL lets readers run beside a writer.
            raw_sql("PRAGMA journal_mode = WAL").execute(&pool).await?;
        }
        raw_sql(AssertSqlSafe(SCHEMA.replace("{identity}", identity)))
            .execute(&pool)
            .await
            .context("Apply the database schema")?;

        Ok(Self { pool })
    }

    /// Creates a workspace to build. With an `idempotency_key` that an earlier call already
    /// used, it creates nothing and returns that call's workspace.
    pub async fn create_workspace(
        &self,
        artifact_pointer: Option<&str>,
        consistency: Consistency,
        idempotency_key: Option<&str>,
    ) -> Result<Keyed<WorkspaceId>> {
        let created = sqlx::query(
            "INSERT INTO workspaces (state, artifact_pointer, model_consistency, \
             external_tool_consistency, workspace_consistency, idempotency_key) \
             VALUES ('requested', $1, $2, $3, $4, $5) \
             ON CONFLICT (idempotency_key) DO NOTHING RETURNING id",
        )
        .bind(artifact_pointer)
        .bind(i64::from(consistency.model))
        .bind(i64::from(consistency.external_tool))
        .bind(i64::from(consistency.workspace))
        .bind(idempotency_key)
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

    /// Marks the workspace and every thread on it dead, in one transaction; the workspace's
    /// owner cleans it up. Repeating it succeeds.
    pub async fn mark_workspace_dead(&self, id: WorkspaceId) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("UPDATE workspaces SET state = 'dead' WHERE id = $1")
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
            "UPDATE workspaces SET state = state WHERE id = $1 AND state <> 'dead' RETURNING id",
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
    pub async fn append_response(
        &self,
        thread: ThreadId,
        responds_to: Option<EventId>,
        data: &Value,
    ) -> Result<Append> {
        let mut transaction = self.pool.begin().await?;
        // Every writer of a thread's log updates its row first, so holding it serializes the
        // checks below with other appends, commits and rollbacks.
        let Some(allocated) = sqlx::query(
            "UPDATE threads SET next_event_id = next_event_id + 1 \
             WHERE id = $1 AND state = 'alive' RETURNING next_event_id",
        )
        .bind(thread.0)
        .fetch_optional(&mut *transaction)
        .await?
        else {
            return Ok(Append::ThreadNotAlive);
        };
        let event_id = allocated.try_get::<i64, _>("next_event_id")? - 1;

        if let Some(request) = responds_to {
            let answerable = sqlx::query(
                "SELECT event_id FROM thread_log q \
                 WHERE q.thread_id = $1 AND q.event_id = $2 AND q.type = 'request' \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM thread_log r \
                       WHERE r.thread_id = q.thread_id AND r.responds_to = q.event_id)",
            )
            .bind(thread.0)
            .bind(request.0)
            .fetch_optional(&mut *transaction)
            .await?;
            if answerable.is_none() {
                return Ok(Append::NotAnswerable);
            }
        }

        sqlx::query(
            "INSERT INTO thread_log \
             (thread_id, event_id, type, responds_to, event_data) \
             VALUES ($1, $2, 'response', $3, $4)",
        )
        .bind(thread.0)
        .bind(event_id)
        .bind(responds_to.map(|id| id.0))
        .bind(data.to_string())
        .execute(&mut *transaction)
        .await
        .context("Append the response")?;
        transaction.commit().await?;

        Ok(Append::Appended(EventId(event_id)))
    }

    /// Log rows after `after`, in order.
    pub async fn read_log(
        &self,
        thread: ThreadId,
        after: EventId,
        limit: i64,
    ) -> Result<Vec<LogRow>> {
        sqlx::query(
            "SELECT event_id, type, target, responds_to, event_data FROM thread_log \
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
                 WHERE id = $2 AND state <> 'dead' RETURNING id",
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

    /// Requests with one of `targets` and no response, on alive threads of the workspaces
    /// `connection` is the responder for, ordered by thread and event.
    ///
    /// # Assumptions
    /// - `targets` is not empty.
    pub async fn pending_requests(
        &self,
        connection: &str,
        targets: &[Target],
    ) -> Result<Vec<PendingRequest>> {
        let placeholders = (2..targets.len() + 2)
            .map(|index| format!("${index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "SELECT t.workspace_id, l.thread_id, l.event_id, l.target, l.event_data \
             FROM thread_log l \
             JOIN threads t ON t.id = l.thread_id \
             JOIN workspaces w ON w.id = t.workspace_id \
             WHERE w.responder = $1 AND t.state = 'alive' AND l.type = 'request' \
               AND l.target IN ({placeholders}) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM thread_log r \
                   WHERE r.thread_id = l.thread_id AND r.responds_to = l.event_id) \
             ORDER BY l.thread_id, l.event_id"
        )))
        .bind(connection);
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

    /// Leases a live thread with work for its harness: a response after the harness's last
    /// entry, or a previous holder whose lease expired without releasing it. The harness's
    /// entries are its `request` and `log` rows. A `rollback` row isn't one, so responses on
    /// either side of it that the harness hasn't seen still count as new.
    pub async fn claim_thread(
        &self,
        owner: &str,
        duration: Duration,
    ) -> Result<Option<ThreadLease>> {
        let now = now_millis();
        let row = sqlx::query(AssertSqlSafe(format!(
            "UPDATE threads SET lease_owner = $1, lease_expiration = $2, lease_token = lease_token + 1 \
             WHERE id = ( \
                 SELECT t.id FROM threads t \
                 WHERE t.state = 'alive' \
                   AND (t.lease_expiration IS NULL OR t.lease_expiration < $3) \
                   AND (t.lease_owner IS NOT NULL OR EXISTS ( \
                       SELECT 1 FROM thread_log r \
                       WHERE r.thread_id = t.id AND r.type = 'response' \
                         AND r.event_id > ( \
                             SELECT COALESCE(MAX(h.event_id), 0) FROM thread_log h \
                             WHERE h.thread_id = t.id AND h.type IN ('request', 'log')))) \
                 ORDER BY t.id LIMIT 1) \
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
             WHERE thread_id = $1 AND type IN ('request', 'log')",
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

    /// Leases a live workspace with work: one still to build, requests without responses, or a
    /// previous holder whose lease expired without releasing it.
    pub async fn claim_workspace(
        &self,
        owner: &str,
        duration: Duration,
    ) -> Result<Option<WorkspaceLease>> {
        let now = now_millis();
        let row = sqlx::query(AssertSqlSafe(format!(
            "UPDATE workspaces SET lease_owner = $1, lease_expiration = $2, \
                 lease_token = lease_token + 1 \
             WHERE id = ( \
                 SELECT w.id FROM workspaces w \
                 WHERE w.state <> 'dead' \
                   AND (w.lease_expiration IS NULL OR w.lease_expiration < $3) \
                   AND (w.state = 'requested' OR w.lease_owner IS NOT NULL OR EXISTS ( \
                       SELECT 1 FROM workspace_events e \
                       WHERE e.workspace_id = w.id AND NOT EXISTS ( \
                           SELECT 1 FROM thread_log r \
                           WHERE r.thread_id = e.thread_id \
                             AND r.responds_to = e.request_event_id))) \
                 ORDER BY w.id LIMIT 1) \
               AND (lease_expiration IS NULL OR lease_expiration < $3) \
             RETURNING {WORKSPACE_COLUMNS}, lease_token"
        )))
        .bind(owner)
        .bind(now + millis(duration))
        .bind(now)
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
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_millis() as i64
}

fn millis(duration: Duration) -> i64 {
    duration.as_millis() as i64
}
