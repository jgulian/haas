use serde::{Deserialize, Serialize};

use super::thread_item::{Status, ThreadItem};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Initialize<'a> {
    pub(super) client_info: ClientInfo<'a>,
    pub(super) capabilities: Capabilities,
}

#[derive(Serialize)]
pub(super) struct ClientInfo<'a> {
    pub(super) name: &'a str,
    pub(super) version: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Capabilities {
    pub(super) experimental_api: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadStart<'a> {
    pub(super) model: &'a str,
    pub(super) approval_policy: ApprovalPolicy,
    pub(super) sandbox: SandboxMode,
    pub(super) environments: Vec<TurnEnvironment<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum ApprovalPolicy {
    Never,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum SandboxMode {
    DangerFullAccess,
}

#[derive(Deserialize)]
pub(super) struct ThreadStarted {
    pub(super) thread: Identified,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadResume<'a> {
    pub(super) thread_id: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadRead<'a> {
    pub(super) thread_id: &'a str,
    pub(super) include_turns: bool,
}

/// `thread/read`'s answer, or `thread/resume`'s.
#[derive(Deserialize)]
pub(super) struct ThreadReadResponse {
    thread: ThreadTurns,
}

/// The thread that was read or resumed, with its turns, oldest first.
#[derive(Deserialize)]
struct ThreadTurns {
    turns: Vec<ThreadTurn>,
}

/// One turn of a thread.
#[derive(Deserialize)]
struct ThreadTurn {
    id: String,
    status: Status,
    items: Vec<ThreadItem>,
}

impl ThreadTurn {
    /// The turn's items, up to the first that isn't finished while the turn is
    /// running.
    fn settled_items(self) -> impl Iterator<Item = ThreadItem> {
        let running = self.status == Status::InProgress;

        self.items
            .into_iter()
            .take_while(move |item| !running || item.is_finished())
    }
}

impl ThreadReadResponse {
    /// Whether the thread's turn `turn` is running.
    pub(super) fn runs(&self, turn: &str) -> bool {
        self.thread
            .turns
            .iter()
            .any(|thread_turn| thread_turn.id == turn && thread_turn.status == Status::InProgress)
    }

    /// The thread's settled items ([`ThreadTurn::settled_items`]), oldest first,
    /// each translated to Open Responses items by
    /// [`ThreadItem::into_open_responses`].
    pub(super) fn into_history(self) -> Vec<open_responses::Item> {
        self.thread
            .turns
            .into_iter()
            .flat_map(ThreadTurn::settled_items)
            .flat_map(ThreadItem::into_open_responses)
            .collect()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnStart<'a> {
    pub(super) thread_id: &'a str,
    pub(super) input: Vec<UserInput<'a>>,
    pub(super) environments: Vec<TurnEnvironment<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnEnvironment<'a> {
    pub(super) environment_id: &'a str,
    pub(super) cwd: &'a str,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum UserInput<'a> {
    Text { text: &'a str },
}

/// `turn/steer`'s params: `input` joins turn `expected_turn_id`, which has to
/// be the thread's running turn.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnSteer<'a> {
    pub(super) thread_id: &'a str,
    pub(super) input: Vec<UserInput<'a>>,
    pub(super) expected_turn_id: &'a str,
}

#[derive(Deserialize)]
pub(super) struct TurnStarted {
    pub(super) turn: Identified,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnInterrupt<'a> {
    pub(super) thread_id: &'a str,
    pub(super) turn_id: &'a str,
}

#[derive(Deserialize)]
pub(super) struct Identified {
    pub(super) id: String,
}

#[derive(Deserialize)]
#[serde(tag = "method")]
pub(super) enum ServerMessage {
    #[serde(rename = "turn/started")]
    TurnStarted { params: TurnStarted },
    #[serde(rename = "turn/completed")]
    TurnCompleted,
    #[serde(other)]
    Unhandled,
}
