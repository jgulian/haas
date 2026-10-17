use serde_json::{Value, json};

use super::*;

/// Reads `config` as a create request's `config` part, then its network, as `create` does;
/// any error is a 400.
fn refuses(config: Value) -> bool {
    match serde_json::from_value::<WorkspaceConfig>(config) {
        Err(_) => true,
        Ok(config) => NetworkPolicy::new(config.network.allow, config.network.deny)
            .and_then(|policy| Network::new(policy, config.network.routes))
            .is_err(),
    }
}

#[test]
fn a_malformed_config_is_refused() {
    let refused = [
        (json!({ "unknown": 1 }), "fields are known"),
        (
            json!({ "network": { "allow": ["10.0.0.5"] } }),
            "an address is not a name",
        ),
        (
            json!({ "network": { "routes": ["10.0.0.5:53"] } }),
            "DNS always reaches the host's resolver",
        ),
        (
            json!({ "network": { "routes": ["10.0.0.5"] } }),
            "a route has a port",
        ),
        (json!({ "resources": { "cpus": 0 } }), "a VM has a CPU"),
        (
            json!({ "resources": { "memory_mib": 0 } }),
            "a VM has memory",
        ),
        (
            json!({ "resources": { "gpu": { "kind": "nvidia-l4", "count": 0 } } }),
            "a GPU request asks for one",
        ),
        (
            json!({ "resources": { "gpu": { "kind": "nvidia-l4" } } }),
            "a GPU request has a count",
        ),
        (
            json!({ "image": { "base": "debian-13" } }),
            "only built-in bases",
        ),
    ];
    for (config, reason) in refused {
        assert!(refuses(config), "{reason}");
    }
    assert!(!refuses(json!({})));
}
