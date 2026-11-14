#[cfg(test)]
pub(super) mod tests;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use super::open_responses;
use crate::{
    domain::{Capabilities, Domain, Fault},
    storage::database::send_message_requests::UserMessage,
};

pub(super) const ROOT_AGENT_THREAD: u64 = 0;

pub(crate) trait Harness: Sized {
    type State: Serialize + DeserializeOwned;

    fn setup_vm(setup: &HarnessConfiguration, capabilities: &mut Capabilities);

    async fn start(setup: &HarnessConfiguration, vm: &impl Domain) -> Result<Self, HarnessFault>;

    fn restore(state: Self::State, vm: &impl Domain) -> Self;

    async fn run(
        &mut self,
        vm: &impl Domain,
        inbox: &mut UnboundedReceiver<ToHarness>,
        requests: &UnboundedSender<FromHarness>,
    ) -> Result<(), HarnessFault>;

    async fn checkpoint(&self) -> Result<Self::State, HarnessFault>;
}

#[derive(Debug)]
pub(crate) enum HarnessFault {
    Fault(Fault),
    Unsupported(String),
}

impl From<Fault> for HarnessFault {
    fn from(fault: Fault) -> HarnessFault {
        HarnessFault::Fault(fault)
    }
}

impl From<HarnessFault> for Fault {
    fn from(fault: HarnessFault) -> Fault {
        match fault {
            HarnessFault::Fault(fault) => fault,
            HarnessFault::Unsupported(detail) => {
                unimplemented!("a harness that doesn't support its configuration: {detail}")
            }
        }
    }
}

pub(crate) struct HarnessConfiguration {
    pub(crate) model: String,
    pub(crate) reasoning_effort: Option<open_responses::ReasoningEffort>,
    pub(crate) context_window: u64,
    pub(crate) tools: Vec<open_responses::FunctionTool>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum FromHarness {
    ModelCall {
        call: u64,
        thread: u64,
        request: open_responses::Request,
    },
    ClientToolCall {
        call: u64,
        thread: u64,
        tool_call: open_responses::FunctionCall,
    },
    ToCapability {
        capability: String,
        message: Value,
    },
    Metadata(MetadataUpdate),
    History(Vec<Value>),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum MetadataUpdate {
    NewThread(u64),
    ThreadEnded(u64),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum ToHarness {
    UserMessage(UserMessage),
    /// Asks for the agent's history, which the harness answers with [`FromHarness::History`].
    ReadHistory,
    ModelAnswer {
        call: u64,
        response: open_responses::Response,
    },
    ToolAnswer {
        call: u64,
        result: open_responses::FunctionCallOutput,
    },
    FromCapability {
        capability: String,
        message: Value,
    },
}
