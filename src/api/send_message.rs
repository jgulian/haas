use std::sync::Arc;

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use serde::Deserialize;

use super::{API_STREAM, AgentTunnels};
use crate::{coordinator::Coordinator, harness::ToHarness};

/// What a user sends a session's agent.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum UserMessage {
    /// Joins the running turn, or starts a turn if the agent is idle. With `interrupt`, it ends the
    /// running turn first and starts a new one.
    Steer { text: String, interrupt: bool },
    /// Ends the running turn, and does nothing if the agent is idle.
    Interrupt,
}

/// Sends a message to `session`'s agent over the tunnel to it, which it opens the first time. It's
/// a 404 when no agent of the session is listening, which includes while its agent is starting.
pub(super) async fn send_message(
    State(coordinator): State<Arc<Coordinator>>,
    State(agents): State<AgentTunnels>,
    Path(session): Path<u64>,
    Json(message): Json<UserMessage>,
) -> StatusCode {
    let session = session as i64;
    let agent = {
        let mut agents = agents.lock().await;
        match agents.get(&session) {
            Some(agent) => agent.clone(),
            None => {
                let Some(agent) = coordinator.open_tunnel(session, API_STREAM).await else {
                    return StatusCode::NOT_FOUND;
                };
                let agent = Arc::new(agent);
                agents.insert(session, agent.clone());

                agent
            }
        }
    };

    match message {
        UserMessage::Steer { text, interrupt } => {
            agent.send(ToHarness::Message { text, interrupt }).await
        }
        UserMessage::Interrupt => agent.send(ToHarness::Interrupt).await,
    }

    StatusCode::ACCEPTED
}
