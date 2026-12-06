use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use checkpoint_queue::CheckpointedReceiver;

/// Tracks shared harness runtime state: agent metadata, user messages, and turn history.
pub struct HarnessState;

/// Checkpoint state of a [`HarnessState`].
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HarnessStateSave;

impl HarnessState {
    /// Creates fresh harness state for `agent` in `session` and returns the queue of incoming
    /// [`UserMessage`]s for the harness to read.
    pub async fn create(
        _pool: &PgPool,
        _session: i64,
        _agent: i64,
    ) -> (HarnessState, CheckpointedReceiver<UserMessage>) {
        unimplemented!()
    }

    /// Restores harness state from `save` and returns the queue of incoming [`UserMessage`]s
    /// resuming from the checkpoint.
    pub async fn restore(
        _pool: &PgPool,
        _session: i64,
        _agent: i64,
        _save: HarnessStateSave,
    ) -> (HarnessState, CheckpointedReceiver<UserMessage>) {
        unimplemented!()
    }

    /// Saves the harness state and user-message queue position for a checkpoint.
    pub async fn checkpoint(&self) -> HarnessStateSave {
        unimplemented!()
    }

    /// Appends an Open Responses [`open_responses::Item`] to `thread`'s recorded history.
    pub async fn append_item(&self, _thread: u64, _item: open_responses::Item) {
        unimplemented!()
    }

    /// Records an agent lifecycle update such as a new thread, completed turn, or title change.
    pub async fn report_metadata(&self, _update: MetadataUpdate) {
        unimplemented!()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum MetadataUpdate {
    NewThread(u64),
    ThreadEnded(u64),
    ChangeTitle(String),
}

/// What a user sends a session's agent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserMessage {
    /// Joins the running turn, or starts a turn if the agent is idle. With `interrupt`, it ends the
    /// running turn first and starts a new one.
    Steer { text: String, interrupt: bool },
    /// Ends the running turn, and does nothing if the agent is idle.
    Interrupt,
}
