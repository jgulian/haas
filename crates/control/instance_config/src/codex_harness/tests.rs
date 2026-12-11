use std::collections::HashMap;

use codex::exec_server::ExecServer;
use harness::{McpServer, ModelCallFailure, ModelRequestHandler};
use machine::{Capability, CapabilityAddress};
use network_relay::{Match, NetworkRelayConfig, Route};

use crate::{CapabilitiesConfig, CodexHarness};

#[test]
fn configuring_a_codex_harness_again_changes_nothing() {
    // Setup
    let harness = CodexHarness {
        model: "test-model".to_owned(),
        reasoning_effort: None,
        context_window: 272_000,
        mcp_servers: HashMap::from([(
            "search".to_owned(),
            McpServer {
                url: "http://mcp.test/search".to_owned(),
                credentials: None,
            },
        )]),
        model_request_handler: ModelRequestHandler::Remote {
            url: "http://model.test".to_owned(),
            credentials: "secret".to_owned(),
            on_failure: ModelCallFailure::Fault,
        },
        workspace_archive: None,
    };
    let capabilities = CapabilitiesConfig {
        network_relay: Some(NetworkRelayConfig {
            routes: vec![Route {
                matches: Match::Path("/other".to_owned()),
                machine: 7,
                port: 80,
            }],
            ..NetworkRelayConfig::default()
        }),
        ..CapabilitiesConfig::default()
    };
    let workspace = 2;

    // Execution
    let agent = harness.agent_capabilities(capabilities.clone(), workspace);
    let agent_again = harness.agent_capabilities(agent.clone(), workspace);
    let workspace_capabilities = harness.workspace_capabilities(capabilities);
    let workspace_again = harness.workspace_capabilities(workspace_capabilities.clone());

    // Checks
    assert_eq!(
        (agent_again, workspace_again),
        (agent, workspace_capabilities)
    );
}

#[test]
fn a_codex_agent_s_harness_tells_the_workspace_s_exec_server_about_its_turns() {
    // Setup
    let harness = CodexHarness {
        model: "test-model".to_owned(),
        reasoning_effort: None,
        context_window: 272_000,
        mcp_servers: HashMap::new(),
        model_request_handler: ModelRequestHandler::Remote {
            url: "http://model.test".to_owned(),
            credentials: "secret".to_owned(),
            on_failure: ModelCallFailure::Fault,
        },
        workspace_archive: None,
    };
    let workspace = 2;

    // Execution
    let agent = harness.agent_capabilities(CapabilitiesConfig::default(), workspace);

    // Checks
    assert_eq!(
        agent.harness.unwrap().turn_listeners,
        vec![CapabilityAddress {
            machine: workspace,
            name: ExecServer::name().to_owned(),
        }]
    );
}
