#[cfg(test)]
mod tests;

use std::collections::HashMap;

use codex::app_server::AppServerConfig;
use codex::exec_server::{self, ExecServer, ExecServerConfig, WorkspaceArchive};
use harness::{HarnessConfiguration, McpServer, ModelRequestHandler};
use machine::{Capability, CapabilityAddress};
use network_relay::{Match, NetworkRelayConfig, Route};
use open_responses::ReasoningEffort;
use serde::{Deserialize, Serialize};

use crate::CapabilitiesConfig;

/// A Codex harness for a session: an agent whose commands run in another
/// instance, its workspace. It knows which capabilities that takes on each of
/// the two instances, so nobody writes them by hand.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CodexHarness {
    /// The model the agent runs on.
    pub model: String,
    /// How hard the model reasons, or the model's default.
    pub reasoning_effort: Option<ReasoningEffort>,
    /// The model's context window, in tokens.
    pub context_window: u64,
    /// The MCP servers the agent can call, by name.
    pub mcp_servers: HashMap<String, McpServer>,
    /// Where the agent's model calls go.
    pub model_request_handler: ModelRequestHandler,
    /// The archive unpacked into the workspace before the agent's first
    /// command, if there is one.
    // TODO: we need a better way to pass big data through than just uploading
    // it, the api and the config need to work together somehow or something.
    pub workspace_archive: Option<WorkspaceArchive>,
}

impl CodexHarness {
    /// `capabilities` with this harness's agent on them: the harness, which
    /// tells the exec server in the instance `workspace` when the agent's
    /// turns start and end, the Codex app server, and a relay route from
    /// [`exec_server::RELAY_PATH`] to that exec server. Other relay routes
    /// are kept. It's idempotent: the capabilities it returns come back
    /// unchanged when given to it again.
    pub fn agent_capabilities(
        &self,
        capabilities: CapabilitiesConfig,
        workspace: usize,
    ) -> CapabilitiesConfig {
        let exec_server_route = Match::Path(exec_server::RELAY_PATH.to_owned());
        let mut routes = capabilities.network_relay.unwrap_or_default().routes;
        routes.retain(|route| route.matches != exec_server_route);
        routes.push(Route {
            matches: exec_server_route,
            machine: workspace,
            port: exec_server::PORT,
        });

        let mut mcp_server_names: Vec<String> = self.mcp_servers.keys().cloned().collect();
        mcp_server_names.sort();

        CapabilitiesConfig {
            network_relay: Some(NetworkRelayConfig { routes }),
            harness: Some(HarnessConfiguration {
                mcp_servers: self.mcp_servers.clone(),
                model_request_handler: self.model_request_handler.clone(),
                turn_listeners: vec![CapabilityAddress {
                    machine: workspace,
                    name: ExecServer::name().to_owned(),
                }],
            }),
            codex_app_server: Some(AppServerConfig {
                model: self.model.clone(),
                reasoning_effort: self.reasoning_effort.clone(),
                context_window: self.context_window,
                mcp_servers: mcp_server_names,
            }),
            ..capabilities
        }
    }

    /// `capabilities` with this harness's workspace on them: the exec server
    /// the agent's commands run through, with the workspace archive, and a
    /// relay for the agent to reach it by, keeping the relay's routes if
    /// there is one already. It's idempotent: the capabilities it returns
    /// come back unchanged when given to it again.
    pub fn workspace_capabilities(&self, capabilities: CapabilitiesConfig) -> CapabilitiesConfig {
        CapabilitiesConfig {
            network_relay: Some(capabilities.network_relay.unwrap_or_default()),
            codex_exec_server: Some(ExecServerConfig {
                workspace_archive: self.workspace_archive.clone(),
            }),
            ..capabilities
        }
    }
}
