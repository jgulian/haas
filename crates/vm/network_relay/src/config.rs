use rmpv::Value;
use serde::{Deserialize, Serialize};

/// Configuration for [`crate::NetworkRelay`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkRelayConfig {
    /// The hosts the guest reaches outside its session's network, through the
    /// relay's gateway, by their names, over HTTP and HTTPS. Empty by default,
    /// which keeps the guest inside.
    pub allowed_hosts: Vec<String>,
}

impl NetworkRelayConfig {
    /// Whether the guest reaches outside its session's network at all.
    pub(crate) fn outbound(&self) -> bool {
        !self.allowed_hosts.is_empty()
    }

    /// Whether `host` is one of the allowed hosts, ignoring case and a trailing
    /// dot. There are no wildcards.
    pub(crate) fn allows(&self, host: &str) -> bool {
        let host = host.strip_suffix('.').unwrap_or(host);

        self.allowed_hosts
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(host))
    }
}

impl From<NetworkRelayConfig> for Value {
    fn from(config: NetworkRelayConfig) -> Value {
        rmpv::ext::to_value(config).expect("A NetworkRelayConfig serializes to msgpack")
    }
}

impl From<Value> for NetworkRelayConfig {
    fn from(value: Value) -> NetworkRelayConfig {
        rmpv::ext::from_value(value).expect("A capability's state is a NetworkRelayConfig")
    }
}
