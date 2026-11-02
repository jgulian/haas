use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::domain::{GuestFault, GuestTools};

pub(super) trait Harness: Sized {
    const CHANNELS: &[&str];

    type State: Serialize + DeserializeOwned;

    async fn start(
        setup: &Setup,
        ends: ChannelEnds,
        guest_tools: &GuestTools,
    ) -> Result<Self, GuestFault>;

    fn restore(state: Self::State, ends: ChannelEnds) -> Self;

    async fn run(
        &self,
        inbox: &mut UnboundedReceiver<ToHarness>,
        requests: &UnboundedSender<FromHarness>,
    ) -> Result<(), GuestFault>;

    async fn checkpoint(&self) -> Result<(Self::State, Vec<ThreadEvent>), GuestFault>;
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum FromHarness {
    ModelCall {
        call: CallId,
        thread: Thread,
        request: Value,
    },
    ClientToolCall {
        call: CallId,
        thread: Thread,
        tool_call: ToolCall,
    },
    ToCapability {
        capability: String,
        message: Value,
    },
    NewSubagent(Subagent),
    TurnEnded,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum ToHarness {
    Message(String),
    Interrupt,
    ModelAnswer { call: CallId, events: Vec<Value> },
    ToolAnswer { call: CallId, result: ToolResult },
    FromCapability { capability: String, message: Value },
}
