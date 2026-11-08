#[cfg(test)]
pub(super) mod tests;

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use super::open_responses;
use crate::domain::{Domain, DomainSpecification, GuestFault};

pub(super) const ROOT_AGENT_THREAD: u64 = 0;

pub(super) trait Harness: Sized {
    type State: Serialize + DeserializeOwned;

    fn setup_vm(specification: &mut impl DomainSpecification);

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
pub(super) enum HarnessFault {
    GuestFault(GuestFault),
    Unsupported(String),
}

impl From<GuestFault> for HarnessFault {
    fn from(fault: GuestFault) -> HarnessFault {
        HarnessFault::GuestFault(fault)
    }
}

pub(super) struct HarnessConfiguration {
    pub(super) model: String,
    pub(super) tools: Vec<open_responses::FunctionTool>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum FromHarness {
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
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum MetadataUpdate {
    NewThread(u64),
    ThreadEnded(u64),
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum ToHarness {
    Message(String),
    Interrupt,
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
