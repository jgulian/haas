use std::collections::HashMap;

use network_relay::NetworkRelayConfig;

use crate::{CapabilitiesConfig, CodexHarness, McpServer, ModelRequestHandler};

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
        },
    };
    let capabilities = CapabilitiesConfig {
        network_relay: NetworkRelayConfig {
            allowed_hosts: vec!["example.com".to_owned()],
            ..NetworkRelayConfig::default()
        },
        ..CapabilitiesConfig::default()
    };
    let workspace = 2;
    let address = network_relay::address(workspace).unwrap();

    // Execution
    let agent = harness.agent_capabilities(capabilities.clone(), workspace, address);
    let agent_again = harness.agent_capabilities(agent.clone(), workspace, address);
    let workspace_capabilities = harness.workspace_capabilities(capabilities);
    let workspace_again = harness.workspace_capabilities(workspace_capabilities.clone());

    // Checks
    assert_eq!(
        (agent_again, workspace_again),
        (agent, workspace_capabilities)
    );
}
