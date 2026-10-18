//! A workspace worker's lease on one workspace, and the writes it fences.

use std::{net::SocketAddr, time::Duration};

use anyhow::{Context, Result, ensure};
use chrono::Utc;
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, Postgres, Row, Transaction, types::Json};
use tracing::instrument;

use super::{
    Database, EventId, SequenceIndex, ThreadId, UNCHECKPOINTED, WorkspaceEvent, WorkspaceRecord,
    millis,
};
use crate::vm::Usage;

/// The right to run one workspace. Every write checks that the lease is still held, so a
/// worker whose lease was taken over can't record results or move the checkpoint.
pub struct WorkspaceLease {
    database: Database,
    workspace: WorkspaceRecord,
    token: i64,
}

impl WorkspaceLease {
    pub(super) fn new(database: Database, workspace: WorkspaceRecord, token: i64) -> Self {
        Self {
            database,
            workspace,
            token,
        }
    }

    /// The workspace as it was when claimed.
    pub fn workspace(&self) -> &WorkspaceRecord {
        &self.workspace
    }

    /// Unique to this claim: no other claim of the workspace had or will have it.
    pub(crate) fn token(&self) -> i64 {
        self.token
    }

    /// Extends the lease. Returns `false` when it's no longer held.
    #[instrument(level = "debug", skip_all)]
    pub async fn renew(&self, duration: Duration) -> Result<bool> {
        let renewed = sqlx::query(
            "UPDATE workspaces SET lease_expiration = $1 \
             WHERE id = $2 AND lease_token = $3 AND lease_owner IS NOT NULL RETURNING id",
        )
        .bind(Utc::now().timestamp_millis() + millis(duration))
        .bind(self.workspace.id.0)
        .bind(self.token)
        .fetch_optional(&self.database.pool)
        .await?;

        Ok(renewed.is_some())
    }

    /// Records where this lease's holder listens for the workspace's tunnel. Does nothing if
    /// the lease is no longer held.
    #[instrument(skip_all)]
    pub async fn advertise_tunnel(&self, address: SocketAddr) -> Result<()> {
        sqlx::query("UPDATE workspaces SET tunnel_address = $1 WHERE id = $2 AND lease_token = $3")
            .bind(address.to_string())
            .bind(self.workspace.id.0)
            .bind(self.token)
            .execute(&self.database.pool)
            .await?;

        Ok(())
    }

    /// Records that the workspace is cleaned up, so nothing claims it again, and ends the
    /// lease. Does nothing if it's no longer held.
    ///
    /// # Assumptions
    /// - The workspace is dead.
    #[instrument(skip_all)]
    pub async fn mark_deleted(self) -> Result<()> {
        sqlx::query(
            "UPDATE workspaces SET state = 'deleted', lease_owner = NULL, lease_expiration = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(self.workspace.id.0)
        .bind(self.token)
        .execute(&self.database.pool)
        .await?;

        Ok(())
    }

    /// Ends the lease. Does nothing if it's no longer held.
    #[instrument(skip_all)]
    pub async fn release(self) -> Result<()> {
        sqlx::query(
            "UPDATE workspaces SET lease_owner = NULL, lease_expiration = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(self.workspace.id.0)
        .bind(self.token)
        .execute(&self.database.pool)
        .await?;

        Ok(())
    }

    /// The first request, in the workspace's order, that has no response yet.
    pub async fn next_event(&self) -> Result<Option<WorkspaceEvent>> {
        sqlx::query(
            "SELECT e.sequence_index, e.thread_id, e.request_event_id, l.event_data \
             FROM workspace_events e \
             JOIN thread_log l ON l.thread_id = e.thread_id AND l.event_id = e.request_event_id \
             WHERE e.workspace_id = $1 AND NOT EXISTS ( \
                 SELECT 1 FROM thread_log r \
                 WHERE r.thread_id = e.thread_id AND r.responds_to = e.request_event_id) \
             ORDER BY e.sequence_index LIMIT 1",
        )
        .bind(self.workspace.id.0)
        .fetch_optional(&self.database.pool)
        .await?
        .map(|row| WorkspaceEvent::from_row(&row))
        .transpose()
    }

    /// The workspace's answered requests after `sequence_index`, in order, each with its
    /// response's data.
    ///
    /// # Errors
    /// - The database fails, or a stored request or response isn't JSON.
    #[instrument(skip_all)]
    pub async fn answered_after(
        &self,
        sequence_index: SequenceIndex,
    ) -> Result<Vec<(WorkspaceEvent, Value)>> {
        let rows = sqlx::query(
            "SELECT e.sequence_index, e.thread_id, e.request_event_id, l.event_data, \
                 r.event_data AS response_data \
             FROM workspace_events e \
             JOIN thread_log l ON l.thread_id = e.thread_id AND l.event_id = e.request_event_id \
             JOIN thread_log r ON r.thread_id = e.thread_id AND r.responds_to = e.request_event_id \
             WHERE e.workspace_id = $1 AND e.sequence_index > $2 \
             ORDER BY e.sequence_index",
        )
        .bind(self.workspace.id.0)
        .bind(sequence_index.to_sql())
        .fetch_all(&self.database.pool)
        .await?;

        rows.iter()
            .map(|row| {
                let response = row.try_get::<String, _>("response_data")?;
                Ok((
                    WorkspaceEvent::from_row(row)?,
                    serde_json::from_str(&response).context("Parse response data")?,
                ))
            })
            .collect()
    }

    /// Records an event's response in its thread's log, optional implementation details on
    /// the event, the VM's `usage` as of the answer and, with `checkpoint`, points the
    /// workspace at the save that, with the writes answered offline after it, holds the effects
    /// of the event and every earlier one, all in one statement. Returns the response's event
    /// ID, or `None` when the lease is no longer held, in which case nothing is written.
    ///
    /// # Errors
    /// - The event's request no longer exists (a rollback deleted it) or already has a
    ///   response; nothing is written.
    #[instrument(skip_all, fields(thread = event.thread_id.0))]
    pub async fn respond(
        &self,
        event: &WorkspaceEvent,
        data: &Value,
        metadata: Option<&Value>,
        checkpoint: Option<&str>,
        usage: &Usage,
    ) -> Result<Option<EventId>> {
        // The answer takes its request's issuer, so a client's answer stays hidden from the
        // harness too.
        let row = sqlx::query(
            "WITH request AS ( \
                 SELECT issuer FROM thread_log WHERE thread_id = $6 AND event_id = $7), \
             workspace AS ( \
                 UPDATE workspaces SET vm_usage = $3, \
                     checkpoint_pointer = COALESCE($4, checkpoint_pointer), \
                     checkpoint_through = CASE WHEN $4::TEXT IS NULL THEN checkpoint_through \
                         ELSE $5 END \
                 WHERE id = $1 AND lease_token = $2 AND lease_owner IS NOT NULL \
                   AND EXISTS (SELECT 1 FROM request) \
                 RETURNING id), \
             thread AS ( \
                 UPDATE threads SET next_event_id = next_event_id + 1 \
                 WHERE id = $6 AND EXISTS (SELECT 1 FROM workspace) \
                 RETURNING next_event_id - 1 AS event_id), \
             answer AS ( \
                 INSERT INTO thread_log \
                     (thread_id, event_id, type, responds_to, event_data, issuer) \
                 SELECT $6, thread.event_id, 'response', $7, $8, request.issuer \
                 FROM thread, request \
                 RETURNING event_id), \
             described AS ( \
                 UPDATE workspace_events SET metadata = $9 \
                 WHERE workspace_id = $1 AND sequence_index = $5 AND $9::TEXT IS NOT NULL \
                   AND EXISTS (SELECT 1 FROM workspace)) \
             SELECT (SELECT event_id FROM answer) AS event_id, \
                 EXISTS (SELECT 1 FROM workspaces \
                     WHERE id = $1 AND lease_token = $2 AND lease_owner IS NOT NULL) AS held, \
                 EXISTS (SELECT 1 FROM request) AS requested",
        )
        .bind(self.workspace.id.0)
        .bind(self.token)
        .bind(Json(usage))
        .bind(checkpoint)
        .bind(event.sequence_index.to_sql())
        .bind(event.thread_id.0)
        .bind(event.request.0)
        .bind(data.to_string())
        .bind(metadata.map(Value::to_string))
        .fetch_one(&self.database.pool)
        .await
        .context("Record the workspace response")?;
        if let Some(event_id) = row.try_get::<Option<i64>, _>("event_id")? {
            return Ok(Some(EventId(event_id)));
        }
        ensure!(
            !row.try_get::<bool, _>("held")? || row.try_get::<bool, _>("requested")?,
            "Workspace request {} no longer exists",
            event.request.0
        );

        Ok(None)
    }

    /// Marks a requested workspace ready with its first save, which holds no request, and the
    /// VM's `usage` at that save. A workspace deleted meanwhile stays dead but still points at
    /// the save. Returns `false` when the lease is no longer held, in which case nothing
    /// changes.
    #[instrument(skip_all)]
    pub async fn mark_ready(&self, checkpoint: &str, usage: &Usage) -> Result<bool> {
        let updated = sqlx::query(
            "UPDATE workspaces SET checkpoint_pointer = $1, vm_usage = $4, \
                 state = CASE WHEN state = 'requested' THEN 'ready' ELSE state END \
             WHERE id = $2 AND lease_token = $3 AND lease_owner IS NOT NULL RETURNING id",
        )
        .bind(checkpoint)
        .bind(self.workspace.id.0)
        .bind(self.token)
        .bind(Json(usage))
        .fetch_optional(&self.database.pool)
        .await?;

        Ok(updated.is_some())
    }

    /// Points the workspace at a newly published checkpoint holding every answered request,
    /// with the VM's `usage` at that save; this is the checkpoint's commit. Returns `false`
    /// when the lease is no longer held.
    #[instrument(skip_all)]
    pub async fn set_checkpoint(&self, pointer: &str, usage: &Usage) -> Result<bool> {
        let updated = sqlx::query(
            "UPDATE workspaces SET checkpoint_pointer = $1, vm_usage = $4, \
                 checkpoint_through = COALESCE(( \
                 SELECT MAX(e.sequence_index) FROM workspace_events e \
                 JOIN thread_log r \
                   ON r.thread_id = e.thread_id AND r.responds_to = e.request_event_id \
                 WHERE e.workspace_id = $2), 0) \
             WHERE id = $2 AND lease_token = $3 AND lease_owner IS NOT NULL RETURNING id",
        )
        .bind(pointer)
        .bind(self.workspace.id.0)
        .bind(self.token)
        .bind(Json(usage))
        .fetch_optional(&self.database.pool)
        .await?;

        Ok(updated.is_some())
    }

    /// Rolls back every answer the checkpoint doesn't hold, in one transaction, so the
    /// workspace's requests run again from the checkpoint. In each thread with such an
    /// answer, deletes the first one and every later event of the thread, with the workspace
    /// events of deleted requests, appends a `rollback` row naming the deleted range so log
    /// readers can drop it, and takes the thread's lease away so its current worker can't
    /// write anymore. The answered requests themselves are kept and queued again, and the VM's
    /// usage goes back to the checkpoint's `usage`. Returns `false` when this lease is no
    /// longer held, in which case nothing changes.
    ///
    /// A new holder calls it after taking over a ready workspace whose previous holder's lease
    /// expired, before restoring the VM from the checkpoint:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     participant Old as Previous holder
    ///     participant WS as Workspace service
    ///     participant DB as Database
    ///     participant HM as Harness manager
    ///     participant API
    ///     participant SDK
    ///     Old-xDB: lease expires after a crash, an error or a failed renewal
    ///     WS->>DB: claim the workspace, raising lease_token
    ///     WS->>DB: rollback, in one transaction
    ///     Note over DB: per thread, delete from the first answer after checkpoint_through onward,<br/>revoke the thread lease and append a rollback row,<br/>and reset the VM's usage to the checkpoint's
    ///     Old-xDB: late writes fail the lease_token fence
    ///     HM-xDB: next commit returns LeaseLost, so the session is dropped
    ///     API->>SDK: withdraw model and client requests that were deleted
    ///     WS->>DB: restore the VM, then answer the kept requests again
    ///     HM->>DB: reclaim the thread and reopen the session from the shortened log
    ///     SDK->>API: read the rollback row and drop the events it names
    /// ```
    #[instrument(skip_all)]
    pub async fn rollback(&self, usage: &Usage) -> Result<bool> {
        let mut transaction = self.database.pool.begin().await?;
        if !self.fence(&mut transaction).await? {
            return Ok(false);
        }

        self.set_usage(&mut transaction, usage).await?;
        let cuts = sqlx::query(AssertSqlSafe(format!(
            "SELECT ue.thread_id, MIN(ur.event_id) AS cut {UNCHECKPOINTED} \
             AND ue.workspace_id = $1 GROUP BY ue.thread_id"
        )))
        .bind(self.workspace.id.0)
        .fetch_all(&mut *transaction)
        .await?;
        for cut in cuts {
            let thread = ThreadId(cut.try_get("thread_id")?);
            let from = EventId(cut.try_get("cut")?);
            sqlx::query("DELETE FROM thread_log WHERE thread_id = $1 AND event_id >= $2")
                .bind(thread.0)
                .bind(from.0)
                .execute(&mut *transaction)
                .await?;
            let allocated = sqlx::query(
                "UPDATE threads SET lease_token = lease_token + 1, lease_owner = NULL, \
                     lease_expiration = NULL, next_event_id = next_event_id + 1 \
                 WHERE id = $1 RETURNING next_event_id",
            )
            .bind(thread.0)
            .fetch_one(&mut *transaction)
            .await?;
            let marker = allocated.try_get::<i64, _>("next_event_id")? - 1;
            sqlx::query(
                "INSERT INTO thread_log (thread_id, event_id, type, event_data) \
                 VALUES ($1, $2, 'rollback', $3)",
            )
            .bind(thread.0)
            .bind(marker)
            .bind(json!({ "from": from.0 }).to_string())
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;

        Ok(true)
    }

    async fn set_usage(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        usage: &Usage,
    ) -> Result<()> {
        sqlx::query("UPDATE workspaces SET vm_usage = $1 WHERE id = $2")
            .bind(Json(usage))
            .bind(self.workspace.id.0)
            .execute(&mut **transaction)
            .await?;

        Ok(())
    }

    /// Checks the lease inside `transaction` and locks the workspace row for its duration.
    async fn fence(&self, transaction: &mut Transaction<'_, Postgres>) -> Result<bool> {
        let held = sqlx::query(
            "UPDATE workspaces SET lease_token = lease_token \
             WHERE id = $1 AND lease_token = $2 AND lease_owner IS NOT NULL RETURNING id",
        )
        .bind(self.workspace.id.0)
        .bind(self.token)
        .fetch_optional(&mut **transaction)
        .await?;

        Ok(held.is_some())
    }
}
