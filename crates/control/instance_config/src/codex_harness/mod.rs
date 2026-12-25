#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::iter;
use std::net::Ipv4Addr;

use codex::app_server::AppServerConfig;
use network_relay::{NetworkRelayConfig, Route, RouteCheckpoint};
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
}

/// Where the agent's model calls go, and the credentials they're sent with.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRequestHandler {
    /// A server with OpenAI's Responses API, whose endpoint is `url`. It's sent
    /// Codex's calls as Codex makes them, and `credentials` as a bearer token.
    Remote { url: String, credentials: String },
}

/// A remote MCP server. `credentials`, for a server that takes them, are sent
/// as a bearer token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct McpServer {
    pub url: String,
    pub credentials: Option<String>,
}

impl CodexHarness {
    /// `capabilities` with this harness's agent on them: the Codex app server,
    /// which reaches the exec server in the instance `workspace` at
    /// `exec_server`, and the gateway's routes to its model and MCP servers,
    /// in place of any other. It's idempotent: the capabilities it returns come
    /// back unchanged when given to it again.
    pub fn agent_capabilities(
        &self,
        capabilities: CapabilitiesConfig,
        workspace: usize,
        exec_server: Ipv4Addr,
    ) -> CapabilitiesConfig {
        let mut mcp_server_names: Vec<String> = self.mcp_servers.keys().cloned().collect();
        mcp_server_names.sort();

        CapabilitiesConfig {
            codex_app_server: Some(AppServerConfig {
                model: self.model.clone(),
                reasoning_effort: self.reasoning_effort.clone(),
                context_window: self.context_window,
                gateway: capabilities.network_relay.haas_control(),
                workspace,
                exec_server,
                mcp_servers: mcp_server_names.clone(),
            }),
            network_relay: NetworkRelayConfig {
                routes: self.routes(&mcp_server_names),
                ..capabilities.network_relay
            },
            ..capabilities
        }
    }

    /// The gateway's routes to the model and to each of the MCP servers
    /// `mcp_server_names` names, where the app server tells Codex they are.
    fn routes(&self, mcp_server_names: &[String]) -> Vec<Route> {
        let ModelRequestHandler::Remote { url, credentials } = &self.model_request_handler;
        let model = Route {
            path_prefix: AppServerConfig::MODEL_PATH.to_owned(),
            url: url.clone(),
            credentials: Some(credentials.clone()),
            checkpoint: RouteCheckpoint::Never,
        };
        let mcp_servers = mcp_server_names.iter().map(|name| {
            let server = &self.mcp_servers[name];

            Route {
                path_prefix: AppServerConfig::mcp_path(name),
                url: server.url.clone(),
                credentials: server.credentials.clone(),
                checkpoint: RouteCheckpoint::Never,
            }
        });

        iter::once(model).chain(mcp_servers).collect()
    }

    /// `capabilities` with this harness's workspace on them: the exec server
    /// the agent's commands run through. It's idempotent: the capabilities it
    /// returns come back unchanged when given to it again.
    pub fn workspace_capabilities(&self, capabilities: CapabilitiesConfig) -> CapabilitiesConfig {
        CapabilitiesConfig {
            codex_exec_server: true,
            ..capabilities
        }
    }
}
