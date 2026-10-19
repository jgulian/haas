//! Row types and column values shared by the database's operations.

#[cfg(test)]
mod tests;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Executor, Postgres, Row, postgres::PgRow, types::Json};
use utoipa::ToSchema;

use super::DeviceConfig;
use crate::{harness::HarnessType, workspace::qemu::Recipe};

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, ToSchema,
)]
#[serde(transparent)]
pub struct WorkspaceId(pub i64);

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, ToSchema,
)]
#[serde(transparent)]
pub struct ThreadId(pub i64);

/// An event's position in its thread's log. IDs only increase, even across rollbacks.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, ToSchema,
)]
#[serde(transparent)]
pub struct EventId(pub i64);

/// A request's place in its workspace's queue: the workspace runs its requests in this order.
/// Places start at 1 and only increase.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SequenceIndex(pub u64);

impl SequenceIndex {
    /// Reads a place from a `BIGINT` column, which holds only places this crate wrote.
    pub(super) fn from_sql(value: i64) -> Self {
        Self(u64::try_from(value).expect("A stored sequence index is never negative"))
    }

    /// The place as a `BIGINT` column holds it.
    pub(super) fn to_sql(self) -> i64 {
        i64::try_from(self.0).expect("A sequence index fits in a BIGINT")
    }
}

/// Where a workspace is in its life. It only moves forward: `Requested` becomes `Ready` when
/// [`WorkspaceLease::mark_ready`](super::WorkspaceLease::mark_ready) stores its first save, and
/// either state becomes `Dead` through
/// [`Database::mark_workspace_dead`](super::Database::mark_workspace_dead).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceState {
    /// Created by the API; the workspace service has not built it yet.
    Requested,
    /// Built, with a save to run from.
    Ready,
    /// Deleted by the API. Whoever claims it next cleans it up and marks it deleted.
    Dead,
    /// Deleted and cleaned up: only its final save remains, and nothing claims it again.
    Deleted,
}

impl WorkspaceState {
    fn from_sql(value: &str) -> Result<Self> {
        match value {
            "requested" => Ok(Self::Requested),
            "ready" => Ok(Self::Ready),
            "dead" => Ok(Self::Dead),
            "deleted" => Ok(Self::Deleted),
            other => bail!("Invalid workspace state: {other}"),
        }
    }
}

/// The kind of a log row, from the harness's point of view.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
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

/// Who wrote a request and so owns its answer: the thread's harness, or a client working in the
/// thread's workspace. The harness never sees a client's rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Issuer {
    Harness,
    Client,
}

impl Issuer {
    fn from_sql(value: &str) -> Result<Self> {
        match value {
            "harness" => Ok(Self::Harness),
            "client" => Ok(Self::Client),
            other => bail!("Invalid log row issuer: {other}"),
        }
    }
}

/// Who answers a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum Target {
    Model,
    Workspace,
    /// A tool call the client answers, including the thread's MCP tools.
    Client,
}

impl Target {
    pub(super) fn as_sql(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Workspace => "workspace",
            Self::Client => "client",
        }
    }

    fn from_sql(value: &str) -> Result<Self> {
        match value {
            "model" => Ok(Self::Model),
            "workspace" => Ok(Self::Workspace),
            "client" => Ok(Self::Client),
            other => bail!("Invalid request target: {other}"),
        }
    }
}

/// Which kinds of results, once delivered to a harness, are never rolled back. It belongs to the
/// workspace because only a workspace result is speculative until a checkpoint contains it;
/// every other result is rolled back only because it followed one. Every thread on the workspace,
/// subagents included, follows it.
///
/// The workspace service enforces `workspace` by checkpointing every request. For `model` and
/// `external_tool` requests, the harness manager puts a checkpoint request ahead of a request
/// that would wait, and the request isn't pending until that checkpoint is answered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, ToSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Consistency {
    /// A model request waits until every earlier workspace result in its thread is durable.
    /// Without `workspace`, it can't hold for a thread whose harness calls a `proprietary`
    /// endpoint, so such a thread is refused.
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
    pub setup: Option<String>,
    pub device_config: DeviceConfig,
    /// What the workspace's VM is built from, when not the workspace service's default.
    pub image: Option<Recipe>,
    pub checkpoint_pointer: Option<String>,
    pub consistency: Consistency,
}

impl WorkspaceRecord {
    pub(super) fn from_row(row: &PgRow) -> Result<Self> {
        Ok(Self {
            id: WorkspaceId(row.try_get("id")?),
            state: WorkspaceState::from_sql(&row.try_get::<String, _>("state")?)?,
            artifact_pointer: row.try_get("artifact_pointer")?,
            setup: row.try_get("setup")?,
            device_config: row
                .try_get::<Json<DeviceConfig>, _>("device_config")
                .expect("device_config holds the DeviceConfig haas wrote")
                .0,
            image: row
                .try_get::<Option<Json<Recipe>>, _>("image")
                .expect("image holds the Recipe haas wrote")
                .map(|image| image.0),
            checkpoint_pointer: row.try_get("checkpoint_pointer")?,
            consistency: Consistency {
                model: row.try_get("model_consistency")?,
                external_tool: row.try_get("external_tool_consistency")?,
                workspace: row.try_get("workspace_consistency")?,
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
    pub metadata: ThreadMetadata,
}

/// What a thread was created with, beyond its harness, prompt and tools. Only the model is
/// required; a subagent's child takes its spawn's values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ThreadMetadata {
    /// The model that answers the thread's model requests.
    pub model: String,
    /// The name the thread's parent shows for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The harness's agent profile for the thread, such as `explore`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// The reasoning effort the thread's model calls ask for, such as `high`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// How many ancestors the thread has, 0 for a root. Only the harness manager sets it, for a
    /// child the harness started; the API rejects it.
    #[serde(default)]
    pub depth: u32,
    /// Who makes the thread's model calls. A subagent's child takes its parent's.
    #[serde(default, skip_serializing_if = "ModelCaller::is_client")]
    pub model_calls: ModelCaller,
}

/// Who makes a thread's model calls.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum ModelCaller {
    /// The harness's calls come to HaaS, and the connected client's responder answers each one
    /// as a `model` request in the log, sent only once the workspace's consistency lets it be.
    #[default]
    Client,
    /// The harness makes its own calls, through `endpoint`; no client needs to be connected.
    Harness { endpoint: HarnessEndpoint },
}

/// Where a harness that makes its own model calls sends them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum HarnessEndpoint {
    /// A standard Responses API endpoint, reached through the harness manager, which signs each
    /// call with its own credentials. Each call is a `model` request in the log, sent only once
    /// the workspace's consistency lets it be.
    Standard,
    /// The harness's own vendor endpoint and login, such as Codex with a ChatGPT login. HaaS
    /// never sees the calls, so none is a request in the log and nothing holds one back: what
    /// the harness commits to the log is kept on a best-effort basis.
    Proprietary,
}

impl ModelCaller {
    fn is_client(&self) -> bool {
        *self == Self::Client
    }
}

impl NewThread {
    /// Inserts the thread, whose first log event will get `next_event_id`, in its parent's tree.
    pub(super) async fn insert<'e>(
        &self,
        executor: impl Executor<'e, Database = Postgres>,
        next_event_id: i64,
        idempotency_key: Option<&str>,
    ) -> Result<ThreadId> {
        let row = sqlx::query(
            "INSERT INTO threads (parent_thread_id, root_thread_id, workspace_id, harness, state, \
             system_prompt, available_tools, metadata, next_event_id, idempotency_key) \
             VALUES ($1, (SELECT COALESCE(root_thread_id, id) FROM threads WHERE id = $1), $2, \
                 $3, 'alive', $4, $5, $6, $7, $8) \
             RETURNING id",
        )
        .bind(self.parent_thread_id.map(|id| id.0))
        .bind(self.workspace_id.0)
        .bind(self.harness.as_sql())
        .bind(self.system_prompt.as_deref())
        .bind(Json(&self.available_tools))
        .bind(Json(&self.metadata))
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
    pub metadata: ThreadMetadata,
}

impl ThreadRecord {
    pub(super) fn from_row(row: &PgRow) -> Result<Self> {
        Ok(Self {
            id: ThreadId(row.try_get("id")?),
            parent_thread_id: row
                .try_get::<Option<i64>, _>("parent_thread_id")?
                .map(ThreadId),
            workspace_id: WorkspaceId(row.try_get("workspace_id")?),
            harness: HarnessType::from_sql(&row.try_get::<String, _>("harness")?)?,
            alive: row.try_get::<String, _>("state")? == "alive",
            system_prompt: row.try_get("system_prompt")?,
            available_tools: row
                .try_get::<Json<Value>, _>("available_tools")
                .context("Parse available tools")?
                .0,
            metadata: row
                .try_get::<Json<ThreadMetadata>, _>("metadata")
                .context("Parse thread metadata")?
                .0,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, ToSchema)]
pub struct LogRow {
    pub event_id: EventId,
    #[serde(rename = "type")]
    pub entry_type: EntryType,
    /// Set on requests only.
    pub target: Option<Target>,
    /// Set on responses that answer a request.
    pub responds_to: Option<EventId>,
    pub data: Value,
    /// When the harness did what a `log` row records, in Unix milliseconds on the harness's own
    /// clock, if the harness reported it.
    pub harness_time: Option<i64>,
    /// A response's issuer is its request's.
    #[serde(skip_serializing)]
    pub issuer: Issuer,
}

impl LogRow {
    pub(super) fn from_row(row: &PgRow) -> Result<Self> {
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
            harness_time: row.try_get("harness_time")?,
            issuer: Issuer::from_sql(&row.try_get::<String, _>("issuer")?)?,
        })
    }
}

/// One entry of a harness batch.
#[derive(Clone, Debug, PartialEq)]
pub enum NewEntry {
    /// `harness_time` is when the harness did what `data` records, in Unix milliseconds on the
    /// harness's own clock, if the harness reported it.
    Log {
        data: Value,
        harness_time: Option<i64>,
    },
    Request {
        target: Target,
        data: Value,
    },
}

/// A workspace request waiting for its response, in the workspace's order.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkspaceEvent {
    pub sequence_index: SequenceIndex,
    pub thread_id: ThreadId,
    pub request: EventId,
    pub data: Value,
}

impl WorkspaceEvent {
    pub(super) fn from_row(row: &PgRow) -> Result<Self> {
        Ok(Self {
            sequence_index: SequenceIndex::from_sql(row.try_get("sequence_index")?),
            thread_id: ThreadId(row.try_get("thread_id")?),
            request: EventId(row.try_get("request_event_id")?),
            data: serde_json::from_str(&row.try_get::<String, _>("event_data")?)
                .context("Parse request data")?,
        })
    }
}

/// What a VM has used on the host, measured from outside the guest for the whole VM.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = VmUsage)]
pub struct Usage {
    /// CPU time of the VM's process, its virtual CPUs included.
    pub cpu_ms: u64,
    /// How long some of the VM's work waited for a host CPU.
    pub cpu_stall_ms: u64,
    /// How long some of the VM's work waited on host memory reclaim.
    pub memory_stall_ms: u64,
    /// How long some of the VM's work waited on host IO.
    pub io_stall_ms: u64,
    /// The most resident memory the VM's process held at once.
    pub memory_peak_bytes: u64,
}

impl Usage {
    /// `self` followed by `later`, measured on a later process of the same VM: times add, and
    /// the peak is the higher one.
    pub fn then(self, later: Usage) -> Usage {
        Usage {
            cpu_ms: self.cpu_ms + later.cpu_ms,
            cpu_stall_ms: self.cpu_stall_ms + later.cpu_stall_ms,
            memory_stall_ms: self.memory_stall_ms + later.memory_stall_ms,
            io_stall_ms: self.io_stall_ms + later.io_stall_ms,
            memory_peak_bytes: self.memory_peak_bytes.max(later.memory_peak_bytes),
        }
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

/// The outcome of [`Database::append_client_request`](super::Database::append_client_request).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientRequest {
    Queued(EventId),
    /// The thread's harness is running a step.
    Busy,
    /// The thread is dead or missing.
    ThreadNotAlive,
}

/// A request that nobody has answered yet, on a workspace a responder owns.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingRequest {
    pub workspace_id: WorkspaceId,
    pub thread_id: ThreadId,
    pub request: EventId,
    pub target: Target,
    pub data: Value,
    /// Who makes the thread's model calls.
    pub model_calls: ModelCaller,
}

impl PendingRequest {
    pub(super) fn from_row(row: &PgRow) -> Result<Self> {
        let Json(metadata) = row
            .try_get::<Json<ThreadMetadata>, _>("metadata")
            .context("Parse thread metadata")?;
        Ok(Self {
            workspace_id: WorkspaceId(row.try_get("workspace_id")?),
            thread_id: ThreadId(row.try_get("thread_id")?),
            request: EventId(row.try_get("event_id")?),
            target: Target::from_sql(&row.try_get::<String, _>("target")?)?,
            data: serde_json::from_str(&row.try_get::<String, _>("event_data")?)
                .context("Parse request data")?,
            model_calls: metadata.model_calls,
        })
    }

    /// A model request of a thread whose harness makes its own model calls, which no client
    /// answers.
    pub fn harness_calls_model(&self) -> bool {
        self.target == Target::Model && matches!(self.model_calls, ModelCaller::Harness { .. })
    }
}
