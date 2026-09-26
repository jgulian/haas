use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{database::WorkspaceId, tools::WorkspaceOperation};

/// Harness-neutral events of a thread's log, authored by HaaS or decoded from the harness.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    TurnStarted,
    TurnFinished {
        outcome: TurnOutcome,
    },
    MessageStarted {
        message_id: String,
        role: Role,
    },
    ContentUpdated {
        message_id: String,
        part_id: String,
        kind: ContentKind,
        update: TextUpdate,
    },
    MessageFinished {
        message_id: String,
        reason: Option<String>,
    },
    ToolRequested {
        call_id: String,
        message_id: String,
        tool: String,
        origin: Value,
        args: Value,
        preparation: Option<ToolInvocationPreparation>,
    },
    ToolFinished {
        call_id: String,
        outcome: ToolInvocationOutcome,
        workspace_call: Option<WorkspaceCall>,
    },
    StepStarted {
        message_id: String,
        step_id: String,
    },
    StepFinished {
        message_id: String,
        step_id: String,
        reason: Option<String>,
        usage: Option<TokenUsage>,
    },
    Compacted,
    ThreadStopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    User,
    Assistant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentKind {
    Text,
    Reasoning,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "text", rename_all = "snake_case")]
pub enum TextUpdate {
    /// Replace this part's content. OpenCode emits snapshots as well as deltas.
    Snapshot(String),
    Delta(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TurnOutcome {
    Completed,
    Interrupted { reason: Option<String> },
    Failed { message: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    /// Non-cached input tokens. Cache reads/writes are counted separately.
    pub input: u64,
    /// Output tokens excluding reasoning tokens.
    pub output: u64,
    pub reasoning: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
}

/// How HaaS prepared a tool call; absent when the call was rejected before dispatch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "owner", rename_all = "snake_case")]
pub enum ToolInvocationPreparation {
    Workspace { operation: WorkspaceOperation },
    Subagent,
    Harness { metadata: Value },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ToolInvocationOutcome {
    Completed { response: Value },
    Failed { http_status: u16, error: String },
}

/// The workspace operation a tool call ran as; durable once `number <= workspaces.through`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceCall {
    pub workspace_id: WorkspaceId,
    pub number: u64,
}
