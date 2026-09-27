use anyhow::{Result, bail};
use rusqlite::{Row, types::Type};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    harness::{Event, HarnessType},
    session::{ClientTool, Consistency},
    tools::{WorkspaceOperation, WorkspaceOperationAnalysis},
    workspace::{CheckpointKind, CheckpointSlot},
};

pub type SessionId = String;

/// Database identity; distinct from the harness's native thread ID.
pub type ThreadId = String;
pub type WorkspaceId = String;
pub type EventCursor = u64;

/// A persisted session, including its database-generated identity.
#[derive(Debug, Clone)]
pub struct StoredSessionRecord {
    pub id: SessionId,
    pub workspace_id: WorkspaceId,
    pub consistency: Consistency,
    pub tools: Vec<ClientTool>,
    pub closed: bool,
}

impl StoredSessionRecord {
    pub(super) fn from_row(row: &Row<'_>) -> Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            workspace_id: row.get(1)?,
            consistency: Consistency::from_sql(&row.get::<_, String>(2)?)?,
            tools: serde_json::from_str(&row.get::<_, String>(3)?)?,
            closed: row.get(4)?,
        })
    }
}

/// Session creation input; the initial thread is required.
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub workspace_id: WorkspaceId,
    pub consistency: Consistency,
    pub tools: Vec<ClientTool>,
    pub first_thread: ThreadRecord,
}

/// Thread creation input; the database assigns its identity.
#[derive(Debug, Clone)]
pub struct ThreadRecord {
    /// Database identity of the thread that created this thread, when it is a child.
    pub parent_thread_id: Option<ThreadId>,
    pub harness_type: HarnessType,
    pub harness_thread_id: String,
}

/// A persisted thread, including its database identity and session.
#[derive(Debug, Clone)]
pub struct StoredThreadRecord {
    pub id: ThreadId,
    pub session_id: SessionId,
    pub parent_thread_id: Option<ThreadId>,
    pub harness_type: HarnessType,
    pub harness_thread_id: String,
}

impl StoredThreadRecord {
    pub(super) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            session_id: row.get(1)?,
            parent_thread_id: row.get(2)?,
            harness_type: HarnessType::from_sql(&row.get::<_, String>(3)?)
                .map_err(|_| rusqlite::Error::InvalidQuery)?,
            harness_thread_id: row.get(4)?,
        })
    }
}

/// One row of a thread's log: a normalized event, the native payload it was decoded from, or both.
#[derive(Debug, Clone, PartialEq)]
pub struct EventRecord {
    pub thread_id: ThreadId,
    pub cursor: EventCursor,
    pub event: Option<Event>,
    pub native: Option<Value>,
}

/// A log row to append; at least one of `event` and `native` is set.
#[derive(Debug, Clone)]
pub struct NewEvent {
    pub event: Option<Event>,
    pub native: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceRecord {
    /// Identity supplied by the workspace manager.
    pub id: WorkspaceId,
    pub state: WorkspaceState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkspaceState {
    Live,
    Swapped,
}

impl WorkspaceState {
    pub(super) fn as_sql(&self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Swapped => "swapped",
        }
    }

    pub(super) fn from_sql(value: &str) -> Result<Self> {
        match value {
            "live" => Ok(Self::Live),
            "swapped" => Ok(Self::Swapped),
            other => bail!("Invalid workspace state: {other}"),
        }
    }
}

/// The committed checkpoint; tool calls numbered up to `through` are durable in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkspaceCheckpoint {
    pub slot: CheckpointSlot,
    pub kind: CheckpointKind,
    pub generation: u64,
    pub through: u64,
}

impl WorkspaceCheckpoint {
    pub(super) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            slot: CheckpointSlot::from_sql(row.get(0)?).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(0, Type::Integer, error.into())
            })?,
            kind: CheckpointKind::from_sql(&row.get::<_, String>(1)?).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(1, Type::Text, error.into())
            })?,
            generation: row.get::<_, i64>(2)? as u64,
            through: row.get::<_, i64>(3)? as u64,
        })
    }
}

/// A tool's identity is (workspace_id, number); numbering starts at one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceToolCall {
    pub invocation_id: String,
    pub workspace_id: WorkspaceId,
    pub number: u64,
    pub call: WorkspaceOperation,
    pub analysis: WorkspaceOperationAnalysis,
}

impl WorkspaceToolCall {
    pub(super) fn from_row(workspace_id: &str, row: &Row<'_>) -> Result<Self> {
        Ok(Self {
            invocation_id: row.get(0)?,
            workspace_id: workspace_id.to_owned(),
            number: row.get::<_, i64>(1)? as u64,
            call: serde_json::from_str(&row.get::<_, String>(2)?)?,
            analysis: serde_json::from_str(&row.get::<_, String>(3)?)?,
        })
    }
}
