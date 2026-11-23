use std::collections::HashMap;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use domain::capabilities::list::Capabilities;
use domain::{Domain, Fault};

pub const ROOT_AGENT_THREAD: u64 = 0;

/// The directory in the workspace VM that an agent works in. It's empty, or holds the session's
/// workspace archive.
pub const WORKSPACE: &str = "/workspace";

pub trait Harness: Sized {
    type State: Serialize + DeserializeOwned;

    fn setup_vm(setup: &HarnessConfiguration, capabilities: &mut Capabilities);

    async fn start(setup: &HarnessConfiguration, vm: &impl Domain) -> Result<Self, HarnessFault>;

    /// Makes the harness that was saved as `state`, in the restored `vm`.
    ///
    /// The implementor is responsible for the requests it made that weren't answered at the save,
    /// so whoever runs the harness keeps none of them:
    /// - It makes each unanswered [`FromHarness::ModelCall`] again once it runs, with the same
    ///   `call`.
    /// - It keeps its [`FromHarness::ToCapability`] messages consistent with what its capability
    ///   was already sent, so it sends one again only if its capability doesn't keep it across a
    ///   restore.
    async fn restore(state: Self::State, vm: &impl Domain) -> Result<Self, HarnessFault>;

    async fn run(
        &mut self,
        vm: &impl Domain,
        inbox: &mut UnboundedReceiver<ToHarness>,
        requests: &UnboundedSender<FromHarness>,
    ) -> Result<(), HarnessFault>;

    async fn checkpoint(&self) -> Result<Self::State, HarnessFault>;
}

#[derive(Debug)]
pub enum HarnessFault {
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

pub struct HarnessConfiguration {
    pub model: String,
    pub reasoning_effort: Option<open_responses::ReasoningEffort>,
    pub context_window: u64,
    pub mcp_servers: HashMap<String, McpServer>,
}

/// A remote MCP server. `credentials`, for a server that takes them, are sent as a bearer token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct McpServer {
    pub url: String,
    pub credentials: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FromHarness {
    ModelCall {
        call: u64,
        thread: u64,
        request: open_responses::Request,
    },
    ToCapability {
        capability: String,
        message: Value,
    },
    Metadata(MetadataUpdate),
    History(Vec<Value>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum MetadataUpdate {
    NewThread(u64),
    ThreadEnded(u64),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ToHarness {
    UserMessage(UserMessage),
    /// Asks for the agent's history, which the harness answers with [`FromHarness::History`].
    ReadHistory,
    ModelAnswer {
        call: u64,
        response: open_responses::Response,
    },
    FromCapability {
        capability: String,
        message: Value,
    },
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
