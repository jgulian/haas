use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;

use super::reconfigure_error_status;
use coordinator::{CoordinatorClient, ReconfigureError};

/// Replaces this instance's outbound HTTP, HTTPS and DNS permissions.
/// A saved VM needs its original relay configuration on restore.
pub(super) async fn configure_allowed_hosts(
    State(coordinator): State<CoordinatorClient>,
    Path((session, instance)): Path<(u64, u64)>,
    Json(hosts): Json<Vec<String>>,
) -> StatusCode {
    let result = coordinator
        .reconfigure_instances(session, Some(&[instance]), |_, configs, saved| {
            let relay = &mut configs[0].network_relay;
            if relay.allowed_hosts == hosts {
                return Ok(());
            }
            if saved {
                return Err(ReconfigureError::SavedConfiguration);
            }
            relay.allowed_hosts = hosts;
            Ok(())
        })
        .await;

    match result {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(error) => reconfigure_error_status(error),
    }
}
