use std::{path::Path, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use deadpool_sqlite::{Config, Hook, HookError, Pool, Runtime};
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use serde_json::Value;

use crate::{
    harness::HarnessType,
    tools::{WorkspaceOperation, WorkspaceOperationAnalysis},
    workspace::CheckpointSlot,
};

use super::records::*;

const MAX_CONNECTIONS: usize = 4;

/// Pooled SQLite connections. Each operation runs on Tokio's blocking pool.
#[derive(Clone)]
pub struct SqliteStore {
    pool: Pool,
}

impl SqliteStore {
    /// Opens a file-backed database. In-memory, temporary, and URI databases are
    /// rejected because every pooled connection must see the same database.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let name = path.to_string_lossy();
        ensure!(
            !name.is_empty() && name != ":memory:" && !name.starts_with("file:"),
            "Use a SQLite file path, not an in-memory or temporary database or URI"
        );

        let pool = Config::new(path)
            .builder(Runtime::Tokio1)?
            .max_size(MAX_CONNECTIONS)
            .post_create(Hook::async_fn(|connection, _| {
                Box::pin(async move {
                    connection
                        .interact(configure_connection)
                        .await
                        .map_err(|error| HookError::message(error.to_string()))?
                        .map_err(HookError::Backend)
                })
            }))
            .build()?;
        let store = Self { pool };
        store
            .run(|connection| {
                connection.execute_batch("PRAGMA journal_mode = WAL;")?;
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                transaction.execute_batch(include_str!("schema.sql"))?;

                transaction.commit()?;
                Ok(())
            })
            .await?;
        Ok(store)
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let connection = self.pool.get().await?;
        connection
            .interact(operation)
            .await
            .map_err(|error| anyhow!("SQLite operation failed: {error}"))?
    }
}

fn configure_connection(connection: &mut Connection) -> rusqlite::Result<()> {
    connection.busy_timeout(Duration::from_secs(30))?;
    connection.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = NORMAL;")
}

fn workspace_state(state: &WorkspaceState) -> &'static str {
    match state {
        WorkspaceState::Live => "live",
        WorkspaceState::Swapped => "swapped",
    }
}

fn slot_number(slot: CheckpointSlot) -> i64 {
    match slot {
        CheckpointSlot::One => 1,
        CheckpointSlot::Two => 2,
    }
}

fn checkpoint_row(row: &Row<'_>) -> rusqlite::Result<WorkspaceCheckpoint> {
    Ok(WorkspaceCheckpoint {
        slot: match row.get::<_, i64>(0)? {
            1 => CheckpointSlot::One,
            _ => CheckpointSlot::Two,
        },
        generation: row.get::<_, i64>(1)? as u64,
        through: row.get::<_, i64>(2)? as u64,
    })
}

fn thread_row(row: &Row<'_>) -> rusqlite::Result<StoredThreadRecord> {
    Ok(StoredThreadRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        parent_thread_id: row.get(2)?,
        harness_type: match row.get::<_, String>(3)?.as_str() {
            "opencode" => HarnessType::OpenCode,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        harness_thread_id: row.get(4)?,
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
        "INSERT INTO threads (session_id, parent_thread_id, harness_type, harness_thread_id) VALUES (?1, ?2, ?3, ?4) RETURNING id, session_id, parent_thread_id, harness_type, harness_thread_id",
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

impl SqliteStore {
    pub async fn create_session(&self, session: SessionRecord) -> Result<StoredSessionRecord> {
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
                closed: false,
            })
        })
        .await
    }

    pub async fn get_session(&self, id: &str) -> Result<Option<StoredSessionRecord>> {
        let id = id.to_owned();
        self.run(move |connection| {
            Ok(connection
                .query_row(
                    "SELECT id, workspace_id, closed FROM sessions WHERE id = ?1",
                    [id],
                    |row| {
                        Ok(StoredSessionRecord {
                            id: row.get(0)?,
                            workspace_id: row.get(1)?,
                            closed: row.get(2)?,
                        })
                    },
                )
                .optional()?)
        })
        .await
    }

    pub async fn close_session(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            ensure!(
                connection.execute("UPDATE sessions SET closed = 1 WHERE id = ?1", [&id])? == 1,
                "Session not found: {id}"
            );
            Ok(())
        })
        .await
    }
}

impl SqliteStore {
    pub async fn add_thread(
        &self,
        session_id: &str,
        thread: ThreadRecord,
    ) -> Result<StoredThreadRecord> {
        let session_id = session_id.to_owned();
        self.run(move |connection| insert_thread(connection, &session_id, thread))
            .await
    }

    pub async fn get_thread(&self, id: &str) -> Result<Option<StoredThreadRecord>> {
        let id = id.to_owned();
        self.run(move |connection| Ok(connection.query_row("SELECT id, session_id, parent_thread_id, harness_type, harness_thread_id FROM threads WHERE id = ?1", [id], thread_row).optional()?)).await
    }

    pub async fn list_threads(&self, session_id: &str) -> Result<Vec<StoredThreadRecord>> {
        let session_id = session_id.to_owned();
        self.run(move |connection| {
            require_parent(connection, "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1)", &session_id)?;
            let mut statement = connection.prepare("SELECT id, session_id, parent_thread_id, harness_type, harness_thread_id FROM threads WHERE session_id = ?1 ORDER BY rowid")?;
            Ok(statement.query_map([session_id], thread_row)?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await
    }

    pub(crate) async fn insert_tool_invocation(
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

    pub(crate) async fn finish_tool_invocation(
        &self,
        id: &str,
        outcome: ToolInvocationOutcome,
    ) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            ensure!(connection.execute(
                "UPDATE tool_invocations SET outcome = ?2 WHERE id = ?1 AND outcome IS NULL AND preparation IS NOT NULL",
                params![id, serde_json::to_string(&outcome)?],
            )? == 1, "Invocation is missing, unprepared or already finished: {id}");
            Ok(())
        }).await
    }
}

impl SqliteStore {
    pub async fn append_events(
        &self,
        thread_id: &str,
        events: Vec<Value>,
    ) -> Result<Vec<EventRecord>> {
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
                    cursor += 1;
                    statement.execute(params![thread_id, cursor, serde_json::to_string(&data)?])?;
                    committed.push(EventRecord {
                        thread_id: thread_id.clone(),
                        cursor: cursor as u64,
                        data,
                    });
                }
            }
            transaction.commit()?;
            Ok(committed)
        })
        .await
    }

    pub async fn read_events(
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
                    cursor: cursor as u64,
                    data: serde_json::from_str(&data)?,
                })
            }).collect()
        }).await
    }
}

impl SqliteStore {
    pub async fn create_workspace(&self, workspace: WorkspaceRecord) -> Result<()> {
        self.run(move |connection| {
            connection.execute(
                "INSERT INTO workspaces (id, state) VALUES (?1, ?2)",
                params![workspace.id, workspace_state(&workspace.state)],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn append_tool_call(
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
            let number = previous + 1;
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
                number: number as u64,
                call,
                analysis,
            })
        })
        .await
    }

    pub async fn get_workspace_checkpoint(&self, id: &str) -> Result<Option<WorkspaceCheckpoint>> {
        let id = id.to_owned();
        self.run(move |connection| {
            let checkpoint = connection
                .query_row(
                    "SELECT current_slot, generation, through FROM workspaces WHERE id = ?1 AND current_slot IS NOT NULL",
                    [&id],
                    checkpoint_row,
                )
                .optional()?;
            Ok(checkpoint)
        })
        .await
    }

    /// One transaction flips the committed slot, its generation and the durability watermark.
    pub async fn hibernate_workspace(
        &self,
        id: &str,
        slot: CheckpointSlot,
        generation: u64,
        buffered_from: Option<u64>,
    ) -> Result<WorkspaceCheckpoint> {
        let id = id.to_owned();
        self.run(move |connection| {
            let checkpoint = connection
                .query_row(
                    "UPDATE workspaces SET state = 'swapped', current_slot = ?2, generation = ?3, through = COALESCE(?4 - 1, last_tool_number) WHERE id = ?1 RETURNING current_slot, generation, through",
                    params![
                        id,
                        slot_number(slot),
                        sql_cursor(generation),
                        buffered_from.map(sql_cursor)
                    ],
                    checkpoint_row,
                )
                .optional()?;
            checkpoint.with_context(|| format!("Workspace not found: {id}"))
        })
        .await
    }

    pub async fn get_workspace(&self, id: &str) -> Result<Option<WorkspaceRecord>> {
        let id = id.to_owned();
        self.run(move |connection| {
            let state = connection
                .query_row("SELECT state FROM workspaces WHERE id = ?1", [&id], |row| {
                    row.get::<_, String>(0)
                })
                .optional()?;
            state
                .map(|state| {
                    let state = match state.as_str() {
                        "live" => WorkspaceState::Live,
                        "swapped" => WorkspaceState::Swapped,
                        _ => return Err(anyhow!("Invalid workspace state: {state}")),
                    };
                    Ok(WorkspaceRecord { id, state })
                })
                .transpose()
        })
        .await
    }

    pub async fn set_workspace_state(&self, id: &str, state: WorkspaceState) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            ensure!(
                connection.execute(
                    "UPDATE workspaces SET state = ?1 WHERE id = ?2",
                    params![workspace_state(&state), id]
                )? == 1,
                "Workspace not found: {id}"
            );
            Ok(())
        })
        .await
    }
}
