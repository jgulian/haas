//! Row types and column values shared by the database's operations.

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Any, Executor, Row, any::AnyRow};

use crate::harness::HarnessType;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorkspaceId(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ThreadId(pub i64);

/// An event's position in its thread's log. IDs only increase, even across rollbacks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EventId(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceState {
    /// Created by the API; the workspace service has not built it yet.
    Requested,
    Ready,
    /// Deleted by the API. Its owner cleans it up.
    Dead,
}

impl WorkspaceState {
    fn from_sql(value: &str) -> Result<Self> {
        match value {
            "requested" => Ok(Self::Requested),
            "ready" => Ok(Self::Ready),
            "dead" => Ok(Self::Dead),
            other => bail!("Invalid workspace state: {other}"),
        }
    }
}

/// The kind of a log row, from the harness's point of view.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EntryType {
    /// Written by the harness: work it needs from someone else.
    Request,
    /// Written by others and addressed to the harness.
    Response,
    /// Written by the harness, answering nothing.
    Log,
    /// Written by a rollback: `{"from"}`, the first event it deleted. It deleted everything from
    /// there up to itself.
    /// Harnesses skip it, and log readers drop the events it names.
    Rollback,
}

impl EntryType {
    pub(super) fn as_sql(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Response => "response",
            Self::Log => "log",
            Self::Rollback => "rollback",
        }
    }

    fn from_sql(value: &str) -> Result<Self> {
        match value {
            "request" => Ok(Self::Request),
            "response" => Ok(Self::Response),
            "log" => Ok(Self::Log),
            "rollback" => Ok(Self::Rollback),
            other => bail!("Invalid log entry type: {other}"),
        }
    }
}

/// Who answers a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Target {
    Model,
    Workspace,
    /// A tool call the client answers, including the thread's MCP tools.
    Client,
    /// A subagent: a child thread answers it.
    Thread,
}

impl Target {
    pub(super) fn as_sql(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Workspace => "workspace",
            Self::Client => "client",
            Self::Thread => "thread",
        }
    }

    fn from_sql(value: &str) -> Result<Self> {
        match value {
            "model" => Ok(Self::Model),
            "workspace" => Ok(Self::Workspace),
            "client" => Ok(Self::Client),
            "thread" => Ok(Self::Thread),
            other => bail!("Invalid request target: {other}"),
        }
    }
}

/// Which kinds of results, once delivered to a harness, are never rolled back. It belongs to the
/// workspace because only a workspace result is speculative until a checkpoint contains it;
/// every other result is rolled back only because it followed one. Every thread on the workspace,
/// subagents included, follows it. A subagent request always waits, so it's never rolled back.
///
/// Status: stored when a workspace is created. The executors that wait on it don't exist yet.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Consistency {
    /// A model request waits until every earlier workspace result in its thread is durable.
    pub model: bool,
    /// A client tool request waits until every earlier workspace result in its thread
    /// is durable.
    pub external_tool: bool,
    /// A workspace result is delivered only once a checkpoint contains it, so nothing is ever
    /// rolled back and the other two hold as well.
    pub workspace: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceRecord {
    pub id: WorkspaceId,
    pub state: WorkspaceState,
    pub artifact_pointer: Option<String>,
    pub checkpoint_pointer: Option<String>,
    pub consistency: Consistency,
}

impl WorkspaceRecord {
    pub(super) fn from_row(row: &AnyRow) -> Result<Self> {
        Ok(Self {
            id: WorkspaceId(row.try_get("id")?),
            state: WorkspaceState::from_sql(&row.try_get::<String, _>("state")?)?,
            artifact_pointer: row.try_get("artifact_pointer")?,
            checkpoint_pointer: row.try_get("checkpoint_pointer")?,
            consistency: Consistency {
                model: row.try_get::<i64, _>("model_consistency")? == 1,
                external_tool: row.try_get::<i64, _>("external_tool_consistency")? == 1,
                workspace: row.try_get::<i64, _>("workspace_consistency")? == 1,
            },
        })
    }
}

/// A thread to create. A subagent's child names its parent and the parent's workspace.
#[derive(Clone, Debug, PartialEq)]
pub struct NewThread {
    pub parent_thread_id: Option<ThreadId>,
    pub workspace_id: WorkspaceId,
    pub harness: HarnessType,
    pub system_prompt: Option<String>,
    pub available_tools: Value,
}

impl NewThread {
    /// Inserts the thread, whose first log event will get `next_event_id`.
    pub(super) async fn insert<'e>(
        &self,
        executor: impl Executor<'e, Database = Any>,
        next_event_id: i64,
        idempotency_key: Option<&str>,
    ) -> Result<ThreadId> {
        let row = sqlx::query(
            "INSERT INTO threads (parent_thread_id, workspace_id, harness, state, system_prompt, \
             available_tools, next_event_id, idempotency_key) \
             VALUES ($1, $2, $3, 'alive', $4, $5, $6, $7) RETURNING id",
        )
        .bind(self.parent_thread_id.map(|id| id.0))
        .bind(self.workspace_id.0)
        .bind(self.harness.as_sql())
        .bind(self.system_prompt.as_deref())
        .bind(self.available_tools.to_string())
        .bind(next_event_id)
        .bind(idempotency_key)
        .fetch_one(executor)
        .await?;

        Ok(ThreadId(row.try_get("id")?))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ThreadRecord {
    pub id: ThreadId,
    pub parent_thread_id: Option<ThreadId>,
    pub workspace_id: WorkspaceId,
    pub harness: HarnessType,
    pub alive: bool,
    pub system_prompt: Option<String>,
    pub available_tools: Value,
}

impl ThreadRecord {
    pub(super) fn from_row(row: &AnyRow) -> Result<Self> {
        Ok(Self {
            id: ThreadId(row.try_get("id")?),
            parent_thread_id: row
                .try_get::<Option<i64>, _>("parent_thread_id")?
                .map(ThreadId),
            workspace_id: WorkspaceId(row.try_get("workspace_id")?),
            harness: HarnessType::from_sql(&row.try_get::<String, _>("harness")?)?,
            alive: row.try_get::<String, _>("state")? == "alive",
            system_prompt: row.try_get("system_prompt")?,
            available_tools: serde_json::from_str(&row.try_get::<String, _>("available_tools")?)
                .context("Parse available tools")?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct LogRow {
    pub event_id: EventId,
    #[serde(rename = "type")]
    pub entry_type: EntryType,
    /// Set on requests only.
    pub target: Option<Target>,
    /// Set on responses that answer a request.
    pub responds_to: Option<EventId>,
    pub data: Value,
}

impl LogRow {
    pub(super) fn from_row(row: &AnyRow) -> Result<Self> {
        Ok(Self {
            event_id: EventId(row.try_get("event_id")?),
            entry_type: EntryType::from_sql(&row.try_get::<String, _>("type")?)?,
            target: row
                .try_get::<Option<String>, _>("target")?
                .map(|target| Target::from_sql(&target))
                .transpose()?,
            responds_to: row.try_get::<Option<i64>, _>("responds_to")?.map(EventId),
            data: serde_json::from_str(&row.try_get::<String, _>("event_data")?)
                .context("Parse event data")?,
        })
    }
}

/// One entry of a harness batch.
#[derive(Clone, Debug, PartialEq)]
pub enum NewEntry {
    Log(Value),
    Request {
        target: Target,
        data: Value,
    },
    /// A `Target::Thread` request, whose child thread is created in the same transaction
    /// with `prompt` as its first response.
    Subagent {
        data: Value,
        child: NewThread,
        prompt: Value,
    },
}

/// A workspace request waiting for its response, in the workspace's order.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkspaceEvent {
    pub sequence_index: i64,
    pub thread_id: ThreadId,
    pub request: EventId,
    pub data: Value,
}

impl WorkspaceEvent {
    pub(super) fn from_row(row: &AnyRow) -> Result<Self> {
        Ok(Self {
            sequence_index: row.try_get("sequence_index")?,
            thread_id: ThreadId(row.try_get("thread_id")?),
            request: EventId(row.try_get("request_event_id")?),
            data: serde_json::from_str(&row.try_get::<String, _>("event_data")?)
                .context("Parse request data")?,
        })
    }
}

/// The outcome of an insert that carries a client-chosen key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keyed<T> {
    Created(T),
    /// An earlier insert used the same key; nothing new was written.
    Existing(T),
}

/// The outcome of [`Database::append_response`](super::Database::append_response).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Append {
    Appended(EventId),
    /// The thread is dead or missing.
    ThreadNotAlive,
    /// `responds_to` names no request in the thread (for example one a rollback deleted), or
    /// that request already has a response.
    NotAnswerable,
}

/// A request that nobody has answered yet, on a workspace a responder owns.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingRequest {
    pub workspace_id: WorkspaceId,
    pub thread_id: ThreadId,
    pub request: EventId,
    pub target: Target,
    pub data: Value,
}

impl PendingRequest {
    pub(super) fn from_row(row: &AnyRow) -> Result<Self> {
        Ok(Self {
            workspace_id: WorkspaceId(row.try_get("workspace_id")?),
            thread_id: ThreadId(row.try_get("thread_id")?),
            request: EventId(row.try_get("event_id")?),
            target: Target::from_sql(&row.try_get::<String, _>("target")?)?,
            data: serde_json::from_str(&row.try_get::<String, _>("event_data")?)
                .context("Parse request data")?,
        })
    }
}
