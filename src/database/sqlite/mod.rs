use std::{fmt::Display, path::Path, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use deadpool_sqlite::{Config, Hook, HookError, Pool, Runtime};
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params, types::Type};

use crate::{
    harness::{Event, HarnessType, WorkspaceCall},
    session::Consistency,
    tools::{WorkspaceOperation, WorkspaceOperationAnalysis},
    workspace::{CheckpointKind, CheckpointSlot},
};

use super::records::*;

const MAX_CONNECTIONS: usize = 4;

// There's a lot of bad code here, the Enum => name should be a member of the
// specific enum we should fix this.
// TODO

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

fn consistency_name(consistency: Consistency) -> &'static str {
    match consistency {
        Consistency::Interactive => "interactive",
        Consistency::Full => "full",
    }
}

fn session_row(row: &Row<'_>) -> Result<StoredSessionRecord> {
    Ok(StoredSessionRecord {
        id: row.get(0)?,
        workspace_id: row.get(1)?,
        consistency: match row.get::<_, String>(2)?.as_str() {
            "interactive" => Consistency::Interactive,
            "full" => Consistency::Full,
            other => return Err(anyhow!("Invalid session consistency: {other}")),
        },
        tools: serde_json::from_str(&row.get::<_, String>(3)?)?,
        closed: row.get(4)?,
    })
}

fn slot_number(slot: CheckpointSlot) -> i64 {
    match slot {
        CheckpointSlot::One => 1,
        CheckpointSlot::Two => 2,
    }
}

fn checkpoint_kind(kind: CheckpointKind) -> &'static str {
    match kind {
        CheckpointKind::Persist => "persist",
        CheckpointKind::Hibernate => "hibernate",
    }
}

fn checkpoint_row(row: &Row<'_>) -> rusqlite::Result<WorkspaceCheckpoint> {
    Ok(WorkspaceCheckpoint {
        slot: match row.get::<_, i64>(0)? {
            1 => CheckpointSlot::One,
            2 => CheckpointSlot::Two,
            other => return Err(invalid_column(0, Type::Integer, "slot", other)),
        },
        kind: match row.get::<_, String>(1)?.as_str() {
            "persist" => CheckpointKind::Persist,
            "hibernate" => CheckpointKind::Hibernate,
            other => return Err(invalid_column(1, Type::Text, "kind", other)),
        },
        generation: row.get::<_, i64>(2)? as u64,
        through: row.get::<_, i64>(3)? as u64,
    })
}

fn invalid_column(
    index: usize,
    column_type: Type,
    name: &str,
    value: impl Display,
) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        index,
        column_type,
        anyhow!("Invalid checkpoint {name}: {value}").into(),
    )
}

fn tool_call_row(workspace_id: &str, row: &Row<'_>) -> Result<WorkspaceToolCall> {
    Ok(WorkspaceToolCall {
        invocation_id: row.get(0)?,
        workspace_id: workspace_id.to_owned(),
        number: row.get::<_, i64>(1)? as u64,
        call: serde_json::from_str(&row.get::<_, String>(2)?)?,
        analysis: serde_json::from_str(&row.get::<_, String>(3)?)?,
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
                "INSERT INTO sessions (workspace_id, consistency, tools) VALUES (?1, ?2, ?3) RETURNING id",
                params![
                    &session.workspace_id,
                    consistency_name(session.consistency),
                    serde_json::to_string(&session.tools)?,
                ],
                |row| row.get::<_, String>(0),
            )?;
            insert_thread(&transaction, &id, session.first_thread)?;
            transaction.commit()?;
            Ok(StoredSessionRecord {
                id,
                workspace_id: session.workspace_id,
                consistency: session.consistency,
                tools: session.tools,
                closed: false,
            })
        })
        .await
    }

    pub async fn get_session(&self, id: &str) -> Result<Option<StoredSessionRecord>> {
        let id = id.to_owned();
        self.run(move |connection| {
            connection
                .prepare(
                    "SELECT id, workspace_id, consistency, tools, closed FROM sessions WHERE id = ?1",
                )?
                .query([id])?
                .next()?
                .map(session_row)
                .transpose()
        })
        .await
    }

    pub async fn close_session(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure!(
                transaction.execute("UPDATE sessions SET closed = 1 WHERE id = ?1", [&id])? == 1,
                "Session not found: {id}"
            );
            transaction.commit()?;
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
}

/// Read access to one thread's log inside an append transaction.
fn select_events(
    connection: &Connection,
    thread_id: &str,
    after: EventCursor,
    limit: usize,
) -> Result<Vec<EventRecord>> {
    let mut statement = connection.prepare_cached(
        "SELECT cursor, event, native FROM events WHERE thread_id = ?1 AND cursor > ?2 ORDER BY cursor LIMIT ?3",
    )?;
    let rows = statement.query_map(
        params![thread_id, sql_cursor(after), sql_limit(limit)],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        },
    )?;
    rows.map(|row| {
        let (cursor, event, native) = row?;
        Ok(EventRecord {
            thread_id: thread_id.to_owned(),
            cursor: cursor as u64,
            event: event.as_deref().map(serde_json::from_str).transpose()?,
            native: native.as_deref().map(serde_json::from_str).transpose()?,
        })
    })
    .collect()
}

/// Appends at the thread's next cursors and applies each event to thread state; callers hold an
/// immediate transaction.
fn insert_events(
    connection: &Connection,
    thread_id: &str,
    events: Vec<NewEvent>,
) -> Result<Vec<EventRecord>> {
    let mut cursor: i64 = connection.query_row(
        "SELECT COALESCE(MAX(cursor), 0) FROM events WHERE thread_id = ?1",
        [thread_id],
        |row| row.get(0),
    )?;
    let mut statement = connection.prepare_cached(
        "INSERT INTO events (thread_id, cursor, event, native) VALUES (?1, ?2, ?3, ?4)",
    )?;
    let mut committed = Vec::with_capacity(events.len());
    for NewEvent { event, native } in events {
        cursor += 1;
        statement.execute(params![
            thread_id,
            cursor,
            event.as_ref().map(serde_json::to_string).transpose()?,
            native.as_ref().map(serde_json::to_string).transpose()?,
        ])?;
        match &event {
            Some(Event::TurnStarted) => set_active(connection, thread_id, true)?,
            Some(Event::TurnFinished { .. }) => set_active(connection, thread_id, false)?,
            _ => {}
        }
        committed.push(EventRecord {
            thread_id: thread_id.to_owned(),
            cursor: cursor as u64,
            event,
            native,
        });
    }
    Ok(committed)
}

fn set_active(connection: &Connection, thread_id: &str, active: bool) -> Result<()> {
    connection.execute(
        "UPDATE threads SET active = ?2 WHERE id = ?1",
        params![thread_id, active],
    )?;
    Ok(())
}

impl SqliteStore {
    pub async fn append_events(
        &self,
        thread_id: &str,
        events: Vec<NewEvent>,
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
            let committed = insert_events(&transaction, &thread_id, events)?;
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
            require_parent(
                connection,
                "SELECT EXISTS(SELECT 1 FROM threads WHERE id = ?1)",
                &thread_id,
            )?;
            select_events(connection, &thread_id, after, limit)
        })
        .await
    }

    /// The workspace operation recorded for a tool invocation, when this database holds it.
    pub(crate) async fn workspace_call(
        &self,
        workspace_id: &str,
        invocation_id: &str,
    ) -> Result<Option<WorkspaceCall>> {
        let workspace_id = workspace_id.to_owned();
        let invocation_id = invocation_id.to_owned();
        self.run(move |connection| {
            let number = connection
                .query_row(
                    "SELECT number FROM workspace_tool_calls WHERE workspace_id = ?1 AND invocation_id = ?2",
                    params![workspace_id, invocation_id],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?;
            Ok(number.map(|number| WorkspaceCall {
                workspace_id,
                number: number as u64,
            }))
        })
        .await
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
                    "SELECT current_slot, kind, generation, through FROM workspaces WHERE id = ?1 AND current_slot IS NOT NULL",
                    [&id],
                    checkpoint_row,
                )
                .optional()?;
            Ok(checkpoint)
        })
        .await
    }

    /// One transaction flips the slot pointer, kind, generation and `through`; hibernating swaps.
    pub async fn commit_workspace_checkpoint(
        &self,
        id: &str,
        slot: CheckpointSlot,
        kind: CheckpointKind,
        generation: u64,
        buffered_from: Option<u64>,
    ) -> Result<WorkspaceCheckpoint> {
        let id = id.to_owned();
        let state = match kind {
            CheckpointKind::Persist => WorkspaceState::Live,
            CheckpointKind::Hibernate => WorkspaceState::Swapped,
        };
        self.run(move |connection| {
            let checkpoint = connection
                .query_row(
                    "UPDATE workspaces SET state = ?2, current_slot = ?3, kind = ?4, generation = ?5, through = COALESCE(?6 - 1, last_tool_number) WHERE id = ?1 RETURNING current_slot, kind, generation, through",
                    params![
                        id,
                        workspace_state(&state),
                        slot_number(slot),
                        checkpoint_kind(kind),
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

    /// Marks a write the workspace accepted, so a restore replays it until a checkpoint holds it.
    pub async fn accept_tool_call(&self, id: &str, number: u64) -> Result<()> {
        let id = id.to_owned();
        self.run(move |connection| {
            ensure!(
                connection.execute(
                    "UPDATE workspace_tool_calls SET accepted = 1 WHERE workspace_id = ?1 AND number = ?2",
                    params![id, sql_cursor(number)]
                )? == 1,
                "Workspace tool call not found: {id}/{number}"
            );
            Ok(())
        })
        .await
    }

    /// Accepted calls above the committed checkpoint's `through`, in order.
    pub async fn pending_tool_calls(&self, id: &str) -> Result<Vec<WorkspaceToolCall>> {
        let id = id.to_owned();
        self.run(move |connection| {
            let mut statement = connection.prepare(
                "SELECT c.invocation_id, c.number, c.call, c.analysis FROM workspace_tool_calls c JOIN workspaces w ON w.id = c.workspace_id WHERE c.workspace_id = ?1 AND c.accepted = 1 AND c.number > w.through ORDER BY c.number",
            )?;
            let mut rows = statement.query([&id])?;
            let mut calls = Vec::new();
            while let Some(row) = rows.next()? {
                calls.push(tool_call_row(&id, row)?);
            }

            Ok(calls)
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
