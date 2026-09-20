use crate::harness::HarnessType;
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use async_trait::async_trait;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use serde_json::Value;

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

fn thread_row(row: &Row<'_>) -> rusqlite::Result<ThreadRecord> {
    let status: String = row.get(4)?;
    let status = match status.as_str() {
        "active" => ThreadStatus::Active,
        "inactive" => ThreadStatus::Inactive,
        "failed" => ThreadStatus::Failed,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(ThreadRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        harness_type: match row.get::<_, String>(2)?.as_str() {
            "opencode" => HarnessType::OpenCode,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        harness_thread_id: row.get(3)?,
        status,
    })
}

fn insert_thread(
    connection: &Connection,
    session_id: &str,
    thread: NewThread,
) -> Result<ThreadRecord> {
    let harness_type = match thread.harness_type {
        HarnessType::OpenCode => "opencode",
    };

    Ok(connection.query_row(
        "INSERT INTO threads (session_id, harness_type, harness_thread_id, status) VALUES (?1, ?2, ?3, 'active') RETURNING id, session_id, harness_type, harness_thread_id, status",
        params![session_id, harness_type, thread.harness_thread_id], thread_row,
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
    async fn create_session(&self, session: NewSession) -> Result<SessionRecord> {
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
            Ok(SessionRecord {
                id,
                workspace_id: session.workspace_id,
            })
        })
        .await
    }

    async fn get_session(&self, id: &str) -> Result<Option<SessionRecord>> {
        let id = id.to_owned();
        self.run(move |connection| {
            Ok(connection
                .query_row(
                    "SELECT id, workspace_id FROM sessions WHERE id = ?1",
                    [id],
                    |row| {
                        Ok(SessionRecord {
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
    async fn add_thread(&self, session_id: &str, thread: NewThread) -> Result<ThreadRecord> {
        let session_id = session_id.to_owned();
        self.run(move |connection| insert_thread(connection, &session_id, thread))
            .await
    }

    async fn get_thread(&self, id: &str) -> Result<Option<ThreadRecord>> {
        let id = id.to_owned();
        self.run(move |connection| Ok(connection.query_row("SELECT id, session_id, harness_type, harness_thread_id, status FROM threads WHERE id = ?1", [id], thread_row).optional()?)).await
    }

    async fn list_threads(&self, session_id: &str) -> Result<Vec<ThreadRecord>> {
        let session_id = session_id.to_owned();
        self.run(move |connection| {
            require_parent(connection, "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1)", &session_id)?;
            let mut statement = connection.prepare("SELECT id, session_id, harness_type, harness_thread_id, status FROM threads WHERE session_id = ?1 ORDER BY rowid")?;
            Ok(statement.query_map([session_id], thread_row)?.collect::<rusqlite::Result<Vec<_>>>()?)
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
        call: crate::tools::ToolCall,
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
                "INSERT INTO workspace_tool_calls (workspace_id, number, call) VALUES (?1, ?2, ?3)",
                params![id, number, serde_json::to_string(&call)?],
            )?;
            transaction.commit()?;

            Ok(WorkspaceToolCall {
                workspace_id: id,
                number: u64::try_from(number).context("Invalid negative tool-call number")?,
                call,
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
                "SELECT number, call, committed FROM workspace_tool_calls WHERE workspace_id = ?1 AND number > ?2 ORDER BY number LIMIT ?3",
            )?;
            let rows = statement.query_map(params![id, sql_cursor(after), sql_limit(limit)], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, bool>(2)?))
            })?;
            rows.map(|row| {
                let (number, call, committed) = row?;
                Ok(WorkspaceToolCall {
                    workspace_id: id.clone(),
                    number: u64::try_from(number)
                        .context("Invalid negative tool-call number")?,
                    call: serde_json::from_str(&call)?,
                    committed,
                })
            }).collect()
        }).await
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

    async fn buffer_tool_call(&self, id: &str, call: ToolCall) -> Result<BufferedToolCall> {
        let id = id.to_owned();
        self.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let state: String = transaction
                .query_row("SELECT state FROM workspaces WHERE id = ?1", [&id], |row| {
                    row.get(0)
                })
                .optional()?
                .context("Workspace not found")?;
            ensure!(
                state == "swapped",
                "Cannot buffer a tool call for a live workspace"
            );
            let previous: i64 = transaction.query_row(
                "SELECT COALESCE(MAX(cursor), 0) FROM buffered_tool_calls WHERE workspace_id = ?1",
                [&id],
                |row| row.get(0),
            )?;
            let cursor = previous
                .checked_add(1)
                .context("Tool-call cursor exhausted")?;
            transaction.execute(
                "INSERT INTO buffered_tool_calls (workspace_id, cursor) VALUES (?1, ?2)",
                params![id, cursor],
            )?;
            transaction.commit()?;
            Ok(BufferedToolCall {
                workspace_id: id,
                cursor: u64::try_from(cursor)
                    .context("Invalid negative buffered tool-call cursor")?,
                call,
            })
        })
        .await
    }

    async fn read_buffered_tool_calls(
        &self,
        id: &str,
        after: WriteCursor,
        limit: usize,
    ) -> Result<Vec<BufferedToolCall>> {
        let id = id.to_owned();
        self.run(move |connection| {
            require_parent(connection, "SELECT EXISTS(SELECT 1 FROM workspaces WHERE id = ?1)", &id)?;
            let mut statement = connection.prepare("SELECT cursor FROM buffered_tool_calls WHERE workspace_id = ?1 AND cursor > ?2 ORDER BY cursor LIMIT ?3")?;
            let rows = statement.query_map(params![id, sql_cursor(after), sql_limit(limit)], |row| row.get::<_, i64>(0))?;
            rows.map(|row| {
                Ok(BufferedToolCall {
                    workspace_id: id.clone(),
                    cursor: u64::try_from(row?)
                        .context("Invalid negative buffered tool-call cursor")?,
                    call: ToolCall,
                })
            }).collect()
        }).await
    }
}
