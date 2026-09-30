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
    Consistency, EntryType, EventId, LogRow, NewEntry, NewThread, Target, ThreadId, ThreadRecord,
    WorkspaceEvent, WorkspaceId, WorkspaceRecord, WorkspaceState,
};
pub use thread_lease::{Commit, ThreadLease};
pub use workspace_lease::WorkspaceLease;

const SCHEMA: &str = include_str!("schema.sql");

const WORKSPACE_COLUMNS: &str = "id, state, requestor, artifact_pointer, checkpoint_pointer, \
                                 model_consistency, external_tool_consistency, \
                                 workspace_consistency";

const THREAD_COLUMNS: &str = "id, parent_thread_id, workspace_id, harness, state, system_prompt, \
                              available_tools, requestor";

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

    pub async fn create_workspace(
        &self,
        requestor: &str,
        artifact_pointer: Option<&str>,
        consistency: Consistency,
    ) -> Result<WorkspaceId> {
        let row = sqlx::query(
            "INSERT INTO workspaces (state, requestor, artifact_pointer, model_consistency, \
             external_tool_consistency, workspace_consistency) \
             VALUES ('requested', $1, $2, $3, $4, $5) RETURNING id",
        )
        .bind(requestor)
        .bind(artifact_pointer)
        .bind(i64::from(consistency.model))
        .bind(i64::from(consistency.external_tool))
        .bind(i64::from(consistency.workspace))
        .fetch_one(&self.pool)
        .await?;

        Ok(WorkspaceId(row.try_get("id")?))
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

    /// Marks the workspace dead; its owner cleans it up. Repeating it succeeds.
    pub async fn mark_workspace_dead(&self, id: WorkspaceId) -> Result<()> {
        sqlx::query("UPDATE workspaces SET state = 'dead' WHERE id = $1")
            .bind(id.0)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn create_thread(&self, thread: &NewThread) -> Result<ThreadId> {
        thread.insert(&self.pool, 1).await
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
    ///
    /// # Errors
    /// - The thread is dead or missing.
    /// - `responds_to` names no request in the thread (for example one a revocation deleted),
    ///   or that request already has a response.
    pub async fn append_response(
        &self,
        thread: ThreadId,
        responds_to: Option<EventId>,
        data: &Value,
    ) -> Result<EventId> {
        let mut transaction = self.pool.begin().await?;
        let allocated = sqlx::query(
            "UPDATE threads SET next_event_id = next_event_id + 1 \
             WHERE id = $1 AND state = 'alive' RETURNING next_event_id",
        )
        .bind(thread.0)
        .fetch_optional(&mut *transaction)
        .await?
        .with_context(|| format!("Thread {} is dead or missing", thread.0))?;
        let event_id = allocated.try_get::<i64, _>("next_event_id")? - 1;
        sqlx::query(
            "INSERT INTO thread_log (thread_id, event_id, type, responds_to, event_data) \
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

        Ok(EventId(event_id))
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

    /// Leases a live thread with work for its harness: a response after the harness's last
    /// entry, or a previous holder whose lease expired without releasing it.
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
                             WHERE h.thread_id = t.id AND h.type <> 'response'))) \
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
             WHERE thread_id = $1 AND type <> 'response'",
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
