use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use async_trait::async_trait;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use serde_json::Value;

use crate::{
    harness::HarnessType,
    tools::{WorkspaceOperation, WorkspaceOperationAnalysis},
};

use super::{records::*, store::*};

/// One connection per store. SQLite work runs on Tokio's blocking pool.
#[derive(Clone)]
pub struct SqliteStore {
    connection: Arc<Mutex<Connection>>,
}

impl SqliteStore {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_owned();
        tokio::task::spawn_blocking(move || {
            let mut connection = Connection::open(path)?;
            connection.busy_timeout(Duration::from_secs(5))?;
            connection.execute_batch(
                "PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;",
            )?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute_batch(include_str!("schema.sql"))?;

            transaction.commit()?;
            Ok(Self {
                connection: Arc::new(Mutex::new(connection)),
            })
        })
        .await?
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let connection = self.connection.clone();
        tokio::task::spawn_blocking(move || {
            let mut connection = connection
                .lock()
                .map_err(|_| anyhow!("SQLite connection lock poisoned"))?;
            operation(&mut connection)
        })
        .await?
    }
}

fn workspace_columns(state: WorkspaceState) -> Result<(&'static str, Option<String>)> {
    match state {
        WorkspaceState::Live => Ok(("live", None)),
        WorkspaceState::Swapped { path } => Ok((
            "swapped",
            Some(
                path.into_os_string()
                    .into_string()
                    .map_err(|_| anyhow!("Snapshot path must be valid UTF-8"))?,
            ),
        )),
    }
}

fn thread_row(row: &Row<'_>) -> rusqlite::Result<StoredThreadRecord> {
    let status: String = row.get(5)?;
    let status = match status.as_str() {
        "active" => ThreadStatus::Active,
        "inactive" => ThreadStatus::Inactive,
        "failed" => ThreadStatus::Failed,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(StoredThreadRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        parent_thread_id: row.get(2)?,
        harness_type: match row.get::<_, String>(3)?.as_str() {
            "opencode" => HarnessType::OpenCode,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        harness_thread_id: row.get(4)?,
        status,
    })
}

fn insert_thread(
    connection: &Connection,
    session_id: &str,
    thread: ThreadRecord,
) -> Result<StoredThreadRecord> {
    let harness_type = match thread.harness_type {
        HarnessType::OpenCode => "opencode",
    };

    if let Some(parent_thread_id) = &thread.parent_thread_id {
        let belongs_to_session: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM threads WHERE id = ?1 AND session_id = ?2)",
            params![parent_thread_id, session_id],
            |row| row.get(0),
        )?;
        ensure!(belongs_to_session, "Parent thread not found in session");
    }

    Ok(connection.query_row(
        "INSERT INTO threads (session_id, parent_thread_id, harness_type, harness_thread_id, status) VALUES (?1, ?2, ?3, ?4, 'active') RETURNING id, session_id, parent_thread_id, harness_type, harness_thread_id, status",
        params![session_id, thread.parent_thread_id, harness_type, thread.harness_thread_id], thread_row,
    )?)
}

// SQL is supplied only by the fixed queries below, never by callers.
fn require_parent(connection: &Connection, sql: &str, id: &str) -> Result<()> {
    let exists: bool = connection.query_row(sql, [id], |row| row.get(0))?;
    ensure!(exists, "Record not found: {id}");
    Ok(())
}

fn sql_cursor(cursor: u64) -> i64 {
    i64::try_from(cursor).unwrap_or(i64::MAX)
}

fn sql_limit(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

#[async_trait]
impl SessionStore for SqliteStore {
    async fn create_session(&self, session: SessionRecord) -> Result<StoredSessionRecord> {
        self.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let id = transaction.query_row(
                "INSERT INTO sessions (workspace_id) VALUES (?1) RETURNING id",
                [&session.workspace_id],
                |row| row.get::<_, String>(0),
            )?;
            insert_thread(&transaction, &id, session.first_thread)?;
            transaction.commit()?;
            Ok(StoredSessionRecord {
                id,
                workspace_id: session.workspace_id,
            })
        })
        .await
    }

    async fn get_session(&self, id: &str) -> Result<Option<StoredSessionRecord>> {
        let id = id.to_owned();
        self.run(move |connection| {
            Ok(connection
                .query_row(
                    "SELECT id, workspace_id FROM sessions WHERE id = ?1",
                    [id],
                    |row| {
                        Ok(StoredSessionRecord {
                            id: row.get(0)?,
                            workspace_id: row.get(1)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }
}

#[async_trait]
impl ThreadStore for SqliteStore {
    async fn add_thread(
        &self,
        session_id: &str,
        thread: ThreadRecord,
    ) -> Result<StoredThreadRecord> {
        let session_id = session_id.to_owned();
        self.run(move |connection| insert_thread(connection, &session_id, thread))
            .await
    }

    async fn get_thread(&self, id: &str) -> Result<Option<StoredThreadRecord>> {
        let id = id.to_owned();
        self.run(move |connection| Ok(connection.query_row("SELECT id, session_id, parent_thread_id, harness_type, harness_thread_id, status FROM threads WHERE id = ?1", [id], thread_row).optional()?)).await
    }

    async fn list_threads(&self, session_id: &str) -> Result<Vec<StoredThreadRecord>> {
        let session_id = session_id.to_owned();
        self.run(move |connection| {
            require_parent(connection, "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1)", &session_id)?;
            let mut statement = connection.prepare("SELECT id, session_id, parent_thread_id, harness_type, harness_thread_id, status FROM threads WHERE session_id = ?1 ORDER BY rowid")?;
            Ok(statement.query_map([session_id], thread_row)?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await
    }

    async fn insert_tool_invocation(
        &self,
        thread_id: &str,
        input: ToolInvocationInput,
        start: ToolInvocationStart,
    ) -> Result<ToolInvocationRecord> {
        let thread_id = thread_id.to_owned();
        self.run(move |connection| {
            ensure!(!input.call_id.is_empty() && !input.message_id.is_empty() && !input.tool.is_empty(), "Invocation identifiers are required");
            let (preparation, outcome) = match start {
                ToolInvocationStart::Prepared(preparation) => (Some(preparation), None),
                ToolInvocationStart::Rejected { http_status, error } => (
                    None, Some(ToolInvocationOutcome::Failed { http_status, error }),
                ),
            };
            let id = connection.query_row(
                "INSERT INTO tool_invocations (thread_id, call_id, input, preparation, outcome) VALUES (?1, ?2, ?3, ?4, ?5) RETURNING id",
                params![thread_id, input.call_id, serde_json::to_string(&input)?, preparation.as_ref().map(serde_json::to_string).transpose()?, outcome.as_ref().map(serde_json::to_string).transpose()?],
                |row| row.get::<_, String>(0),
            )?;
            Ok(ToolInvocationRecord { id, thread_id, input, preparation, outcome })
        }).await
    }

    async fn finish_tool_invocation(&self, id: &str, outcome: ToolInvocationOutcome) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            ensure!(connection.execute(
                "UPDATE tool_invocations SET outcome = ?2 WHERE id = ?1 AND outcome IS NULL AND preparation IS NOT NULL",
                params![id, serde_json::to_string(&outcome)?],
            )? == 1, "Invocation is missing, unprepared or already finished: {id}");
            Ok(())
        }).await
    }

    async fn read_tool_invocations(&self, thread_id: &str) -> Result<Vec<ToolInvocationRecord>> {
        let thread_id = thread_id.to_owned();
        self.run(move |connection| {
            require_parent(connection, "SELECT EXISTS(SELECT 1 FROM threads WHERE id = ?1)", &thread_id)?;
            let mut statement = connection.prepare("SELECT id, input, preparation, outcome FROM tool_invocations WHERE thread_id = ?1 ORDER BY rowid")?;
            let rows = statement.query_map([&thread_id], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, Option<String>>(3)?)))?;
            rows.map(|row| {
                let (id, input, preparation, outcome) = row?;
                Ok(ToolInvocationRecord {
                    id, thread_id: thread_id.clone(), input: serde_json::from_str(&input)?,
                    preparation: preparation.map(|value| serde_json::from_str(&value)).transpose()?,
                    outcome: outcome.map(|value| serde_json::from_str(&value)).transpose()?,
                })
            }).collect()
        }).await
    }

    async fn set_thread_status(&self, id: &str, status: ThreadStatus) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            let status = match status {
                ThreadStatus::Active => "active",
                ThreadStatus::Inactive => "inactive",
                ThreadStatus::Failed => "failed",
            };
            ensure!(
                connection.execute(
                    "UPDATE threads SET status = ?1 WHERE id = ?2",
                    params![status, id]
                )? == 1,
                "Thread not found: {id}"
            );
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl EventStore for SqliteStore {
    async fn append_events(&self, thread_id: &str, events: Vec<Value>) -> Result<Vec<EventRecord>> {
        let thread_id = thread_id.to_owned();
        self.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            require_parent(
                &transaction,
                "SELECT EXISTS(SELECT 1 FROM threads WHERE id = ?1)",
                &thread_id,
            )?;
            let mut cursor: i64 = transaction.query_row(
                "SELECT COALESCE(MAX(cursor), 0) FROM events WHERE thread_id = ?1",
                [&thread_id],
                |row| row.get(0),
            )?;
            let mut committed = Vec::with_capacity(events.len());
            {
                let mut statement = transaction
                    .prepare("INSERT INTO events (thread_id, cursor, data) VALUES (?1, ?2, ?3)")?;
                for data in events {
                    cursor = cursor.checked_add(1).context("Event cursor exhausted")?;
                    statement.execute(params![thread_id, cursor, serde_json::to_string(&data)?])?;
                    committed.push(EventRecord {
                        thread_id: thread_id.clone(),
                        cursor: u64::try_from(cursor).context("Invalid negative event cursor")?,
                        data,
                    });
                }
            }
            transaction.commit()?;
            Ok(committed)
        })
        .await
    }

    async fn read_events(
        &self,
        thread_id: &str,
        after: EventCursor,
        limit: usize,
    ) -> Result<Vec<EventRecord>> {
        let thread_id = thread_id.to_owned();
        self.run(move |connection| {
            require_parent(connection, "SELECT EXISTS(SELECT 1 FROM threads WHERE id = ?1)", &thread_id)?;
            let mut statement = connection.prepare("SELECT cursor, data FROM events WHERE thread_id = ?1 AND cursor > ?2 ORDER BY cursor LIMIT ?3")?;
            let rows = statement.query_map(params![thread_id, sql_cursor(after), sql_limit(limit)], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))?;
            rows.map(|row| {
                let (cursor, data) = row?;
                Ok(EventRecord {
                    thread_id: thread_id.clone(),
                    cursor: u64::try_from(cursor).context("Invalid negative event cursor")?,
                    data: serde_json::from_str(&data)?,
                })
            }).collect()
        }).await
    }
}

#[async_trait]
impl WorkspaceStore for SqliteStore {
    async fn create_workspace(&self, workspace: WorkspaceRecord) -> Result<()> {
        self.run(move |connection| {
            let (state, path) = workspace_columns(workspace.state)?;
            connection.execute(
                "INSERT INTO workspaces (id, state, snapshot_path) VALUES (?1, ?2, ?3)",
                params![workspace.id, state, path],
            )?;
            Ok(())
        })
        .await
    }

    async fn append_tool_call(
        &self,
        id: &str,
        call: WorkspaceOperation,
        analysis: WorkspaceOperationAnalysis,
        invocation_id: String,
    ) -> Result<WorkspaceToolCall> {
        let id = id.to_owned();
        self.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let previous: i64 = transaction.query_row(
                "SELECT last_tool_number FROM workspaces WHERE id = ?1",
                [&id],
                |row| row.get(0),
            )?;
            let number = previous
                .checked_add(1)
                .context("Tool-call number exhausted")?;
            transaction.execute(
                "UPDATE workspaces SET last_tool_number = ?2 WHERE id = ?1",
                params![id, number],
            )?;
            transaction.execute(
                "INSERT INTO workspace_tool_calls (workspace_id, number, call, analysis, invocation_id) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    id,
                    number,
                    serde_json::to_string(&call)?,
                    serde_json::to_string(&analysis)?,
                    invocation_id,
                ],
            )?;
            transaction.commit()?;

            Ok(WorkspaceToolCall {
                invocation_id,
                workspace_id: id,
                number: u64::try_from(number).context("Invalid negative tool-call number")?,
                call,
                analysis,
                committed: false,
            })
        })
        .await
    }

    async fn read_tool_calls(
        &self,
        id: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<WorkspaceToolCall>> {
        let id = id.to_owned();
        self.run(move |connection| {
            require_parent(connection, "SELECT EXISTS(SELECT 1 FROM workspaces WHERE id = ?1)", &id)?;
            let mut statement = connection.prepare(
                "SELECT number, call, analysis, committed, invocation_id FROM workspace_tool_calls WHERE workspace_id = ?1 AND number > ?2 ORDER BY number LIMIT ?3",
            )?;
            let rows = statement.query_map(params![id, sql_cursor(after), sql_limit(limit)], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, bool>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })?;
            rows.map(|row| {
                let (number, call, analysis, committed, invocation_id) = row?;
                Ok(WorkspaceToolCall {
                    invocation_id,
                    workspace_id: id.clone(),
                    number: u64::try_from(number)
                        .context("Invalid negative tool-call number")?,
                    call: serde_json::from_str(&call)?,
                    analysis: serde_json::from_str(&analysis)?,
                    committed,
                })
            }).collect()
        }).await
    }

    async fn commit_tool_call(&self, id: &str, number: u64) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            ensure!(
                connection.execute(
                    "UPDATE workspace_tool_calls SET committed = 1 WHERE workspace_id = ?1 AND number = ?2",
                    params![id, sql_cursor(number)]
                )? == 1,
                "Workspace tool call not found: {id}/{number}"
            );
            Ok(())
        })
        .await
    }

    async fn get_workspace(&self, id: &str) -> Result<Option<WorkspaceRecord>> {
        let id = id.to_owned();
        self.run(move |connection| {
            let row = connection
                .query_row(
                    "SELECT state, snapshot_path FROM workspaces WHERE id = ?1",
                    [&id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
                )
                .optional()?;
            row.map(|(state, path)| {
                let state = match state.as_str() {
                    "live" => WorkspaceState::Live,
                    "swapped" => WorkspaceState::Swapped {
                        path: path.context("Missing snapshot path")?.into(),
                    },
                    _ => return Err(anyhow!("Invalid workspace state: {state}")),
                };
                Ok(WorkspaceRecord { id, state })
            })
            .transpose()
        })
        .await
    }

    async fn set_workspace_state(&self, id: &str, state: WorkspaceState) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            let (state, path) = workspace_columns(state)?;
            ensure!(
                connection.execute(
                    "UPDATE workspaces SET state = ?1, snapshot_path = ?2 WHERE id = ?3",
                    params![state, path, id]
                )? == 1,
                "Workspace not found: {id}"
            );
            Ok(())
        })
        .await
    }
}
