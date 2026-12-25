use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;

use super::reconfigure_error_status;
use coordinator::{CoordinatorClient, ReconfigureError};
use instance_config::CapabilitiesConfig;
use network_relay::SessionNetwork;

/// Sets one subnet and HaaS Control address on every frozen instance.
/// Unlisted instances have no address. A session with no instances has
/// nowhere to store the map (404). Saved interfaces can only be reused.
pub(super) async fn configure_network(
    State(coordinator): State<CoordinatorClient>,
    Path(session): Path<u64>,
    Json(network): Json<SessionNetwork>,
) -> StatusCode {
    let reconfigured = coordinator
        .reconfigure_instances(session, None, |ids, configs, saved| {
            apply_network(&network, ids, configs, saved)
        })
        .await;

    match reconfigured {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(error) => reconfigure_error_status(error),
    }
}

/// Validates the requested addresses against the session's sorted member IDs
/// and applies the same map to every relay, including unassigned members.
fn apply_network(
    network: &SessionNetwork,
    ids: &[u64],
    configs: &mut [CapabilitiesConfig],
    saved: bool,
) -> Result<(), ReconfigureError> {
    if saved
        && configs
            .iter()
            .any(|config| config.network() != Some(network))
    {
        return Err(ReconfigureError::SavedConfiguration);
    }
    if !network.is_valid()
        || network
            .addresses
            .keys()
            .any(|&id| ids.binary_search(&(id as u64)).is_err())
    {
        return Err(ReconfigureError::InvalidConfiguration);
    }

    for (&id, config) in ids.iter().zip(configs) {
        config
            .set_network(id as usize, network)
            .ok_or(ReconfigureError::InvalidConfiguration)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use instance_config::CapabilitiesConfig;
    use network_relay::{NetworkRelayConfig, SessionNetwork};

    #[test]
    fn sharing_the_network_preserves_each_relays_allowed_hosts() {
        let network = SessionNetwork {
            haas_control: [192, 168, 1, 1].into(),
            prefix_length: 24,
            addresses: [(1, [192, 168, 1, 40].into())].into(),
        };
        let mut configs = ["a.test", "b.test"].map(|host| CapabilitiesConfig {
            network_relay: NetworkRelayConfig {
                allowed_hosts: vec![host.into()],
                network: None,
                routes: Vec::new(),
            },
            ..CapabilitiesConfig::default()
        });

        super::apply_network(&network, &[1, 2], &mut configs, false).unwrap();

        for (config, host) in configs.into_iter().zip(["a.test", "b.test"]) {
            let relay = config.network_relay;
            assert_eq!(relay.network.as_ref(), Some(&network));
            assert_eq!(relay.allowed_hosts, [host]);
        }
    }
}
