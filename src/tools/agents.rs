//! Subagent requests, answered by the harness manager's agent answerer rather than inside a
//! harness, and their responses. Harnesses translate native tools such as OpenCode's `task` and
//! Codex's `spawn_agent` into these. `tests/fixtures/tools.json` pins the JSON; start at [`AgentRequest`].
//!
//! Status: proposed. The `start_turn` flag, addressing any thread in the tree, and resumable
//! close are proposals awaiting review (see `tool-parity.md`).

use serde::{Deserialize, Serialize};

use crate::database::{EventId, ThreadId};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "agent", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentRequest {
    /// Create a child thread with `prompt` as its first message.
    Spawn(AgentSpawn),
    /// Give a thread in the same tree a message, an interrupt or a close.
    Interact { thread: ThreadId, input: AgentInput },
    /// Resolves when one of `threads` finishes or messages the caller, or when the timeout
    /// passes; without a timeout it waits indefinitely.
    Wait {
        threads: Vec<ThreadId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u64>,
    },
    /// The caller's children and their statuses.
    List,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSpawn {
    pub prompt: String,
    /// The name the harness shows for the child, such as Codex's v2 `task_name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The harness's own agent profile for the child, such as OpenCode's `explore`. Not named
    /// `agent`, which is the request's tag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_type: Option<String>,
    /// How much of the caller's history the child starts with.
    #[serde(default, skip_serializing_if = "Fork::is_none")]
    pub fork: Fork,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
}

/// Codex's `fork_context` is `All` or `None`; its v2 `fork_turns` can also name a turn count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fork {
    #[default]
    None,
    All,
    Turns(u32),
}

impl Fork {
    fn is_none(&self) -> bool {
        *self == Self::None
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentInput {
    /// With `start_turn`, an idle thread starts a turn and a running one is steered; without it
    /// the message only waits for the thread's next turn.
    Message {
        text: String,
        start_turn: bool,
    },
    Interrupt,
    /// The thread finishes but stays resumable: a later message reopens it.
    Close,
}

/// A thread's status as its parent sees it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus {
    Running,
    /// Its last turn completed, with the harness's final answer if it gave one.
    Completed(Option<String>),
    Errored(String),
    Interrupted,
    Closed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentState {
    pub thread: ThreadId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub status: AgentStatus,
}

/// The answers to [`AgentRequest`]s, in the same order of variants, plus the notice.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "agent", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentResponse {
    Spawned {
        thread: ThreadId,
    },
    /// `message` is the log entry of the message written, if the input was a message.
    Interacted {
        previous: AgentStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<EventId>,
    },
    /// The waited-on threads that finished or sent a message, or nothing after a timeout.
    Waited {
        updates: Vec<AgentState>,
        timed_out: bool,
    },
    Listed {
        agents: Vec<AgentState>,
    },
    /// Written to the parent whenever a child's turn ends; answers no request.
    Notify(AgentState),
    /// A message another thread sent this one, with `start_turn` as it was sent; answers no
    /// request.
    Message {
        from: ThreadId,
        text: String,
        start_turn: bool,
    },
}
