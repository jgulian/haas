use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;

use coordinator::{CoordinatorClient, ReconfigureError};
use instance_config::CodexHarness;

/// A request to give a session a Codex harness.
#[derive(Deserialize)]
pub(super) struct ConfigureCodexHarnessRequest {
    /// The instance the agent's commands run in.
    workspace: u64,
    /// The harness to configure.
    harness: CodexHarness,
}

/// Makes `agent` the agent of the body's harness and the body's `workspace` its
/// workspace, both in one [`CoordinatorClient::reconfigure_instances`] with the
/// capabilities [`CodexHarness`] gives. It's a 204, or the status
/// [`reconfigure_error_status`] gives.
pub(super) async fn configure_codex_harness(
    State(coordinator): State<CoordinatorClient>,
    Path(agent): Path<u64>,
    Json(request): Json<ConfigureCodexHarnessRequest>,
) -> StatusCode {
    let ConfigureCodexHarnessRequest { workspace, harness } = request;
    let reconfigured = coordinator
        .reconfigure_instances(
            [agent, workspace],
            |[agent_capabilities, workspace_capabilities]| {
                [
                    harness.agent_capabilities(agent_capabilities, workspace as usize),
                    CodexHarness::workspace_capabilities(workspace_capabilities),
                ]
            },
        )
        .await;

    match reconfigured {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(error) => reconfigure_error_status(error),
    }
}

/// The status a reconfigure failing with `error` answers with: a 404 when an
/// instance isn't there, a 400 when the instances are one instance or in
/// different sessions, and a 409 when their session is Unfrozen or a
/// configuration changed underneath it.
fn reconfigure_error_status(error: ReconfigureError) -> StatusCode {
    match error {
        ReconfigureError::InstanceNotFound => StatusCode::NOT_FOUND,
        ReconfigureError::InstanceRepeated | ReconfigureError::DifferentSessions => {
            StatusCode::BAD_REQUEST
        }
        ReconfigureError::SessionUnfrozen | ReconfigureError::ConfigurationChanged => {
            StatusCode::CONFLICT
        }
    }
}
