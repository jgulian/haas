use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;

use super::reconfigure_error_status;
use coordinator::CoordinatorClient;
use instance_config::CodexHarness;

/// A request to give a session a Codex harness.
#[derive(Deserialize)]
pub(super) struct ConfigureCodexHarnessRequest {
    /// The instance of the session the agent's commands run in.
    workspace: u64,
    /// The harness to configure.
    harness: CodexHarness,
}

/// Makes `session`'s `agent` the agent of the body's harness and the body's
/// `workspace` its workspace, both in one
/// [`CoordinatorClient::reconfigure_instances`] with the capabilities
/// [`CodexHarness`] gives. It's a 204, a 400 when the agent or the workspace
/// has no address on the session's network ([`network_relay::address`]), or
/// the status [`reconfigure_error_status`] gives.
pub(super) async fn configure_codex_harness(
    State(coordinator): State<CoordinatorClient>,
    Path((session, agent)): Path<(u64, u64)>,
    Json(request): Json<ConfigureCodexHarnessRequest>,
) -> StatusCode {
    let ConfigureCodexHarnessRequest { workspace, harness } = request;
    if [agent, workspace]
        .into_iter()
        .any(|instance| network_relay::address(instance as usize).is_none())
    {
        return StatusCode::BAD_REQUEST;
    }

    let reconfigured = coordinator
        .reconfigure_instances(session, Some(&[agent, workspace]), |_, capabilities, _| {
            let [agent, workspace_config] = capabilities else {
                unreachable!("The request selects the agent and workspace")
            };
            *agent = harness.agent_capabilities(agent.clone(), workspace as usize);
            *workspace_config = harness.workspace_capabilities(workspace_config.clone());
            Ok(())
        })
        .await;

    match reconfigured {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(error) => reconfigure_error_status(error),
    }
}
