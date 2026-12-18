use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;

use super::reconfigure_error_status;
use coordinator::{CoordinatorClient, ReconfigureError};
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
/// has no address on the session's network, or
/// the status [`reconfigure_error_status`] gives.
pub(super) async fn configure_codex_harness(
    State(coordinator): State<CoordinatorClient>,
    Path((session, agent)): Path<(u64, u64)>,
    Json(request): Json<ConfigureCodexHarnessRequest>,
) -> StatusCode {
    let ConfigureCodexHarnessRequest { workspace, harness } = request;
    let reconfigured = coordinator
        .reconfigure_instances(session, Some(&[agent, workspace]), |_, capabilities, _| {
            let [agent_config, workspace_config] = capabilities else {
                unreachable!("The request selects the agent and workspace")
            };
            let address = |id| {
                match agent_config.network() {
                    Some(network) => network.addresses.get(&id).copied(),
                    None => network_relay::address(id),
                }
                .ok_or(ReconfigureError::InvalidConfiguration)
            };
            address(agent as usize)?;
            let exec_server = address(workspace as usize)?;

            *agent_config =
                harness.agent_capabilities(agent_config.clone(), workspace as usize, exec_server);
            *workspace_config = harness.workspace_capabilities(workspace_config.clone());
            Ok(())
        })
        .await;

    match reconfigured {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(error) => reconfigure_error_status(error),
    }
}
