use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::Serialize;

use coordinator::CoordinatorClient;

/// The answer to a create-session request.
#[derive(Serialize)]
pub(super) struct CreateSessionResponse {
    /// The new session.
    session: u64,
}

/// Creates a session by [`CoordinatorClient::create_session`]. It's a 201 with
/// the session.
pub(super) async fn create_session(
    State(coordinator): State<CoordinatorClient>,
) -> (StatusCode, Json<CreateSessionResponse>) {
    let session = coordinator.create_session().await;

    (StatusCode::CREATED, Json(CreateSessionResponse { session }))
}
