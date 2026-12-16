use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::Deserialize;

use super::reconfigure_error_status;
use coordinator::{CoordinatorClient, ReconfigureError};
use file_store::FileStore;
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
/// the status [`reconfigure_error_status`] gives. Before that, a harness whose
/// workspace archive isn't an upload in `file_store` is a 400 and reconfigures
/// nothing, and it's a 500 when `file_store` can't tell.
pub(super) async fn configure_codex_harness<F: FileStore>(
    State(coordinator): State<CoordinatorClient>,
    Extension(file_store): Extension<Arc<F>>,
    Path((session, agent)): Path<(u64, u64)>,
    Json(request): Json<ConfigureCodexHarnessRequest>,
) -> StatusCode {
    let ConfigureCodexHarnessRequest { workspace, harness } = request;
    if let Some(upload) = harness.workspace_archive {
        match upload.exists(&*file_store).await {
            Ok(true) => {}
            Ok(false) => return StatusCode::BAD_REQUEST,
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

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
