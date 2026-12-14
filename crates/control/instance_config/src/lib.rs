mod codex_harness;
#[cfg(test)]
mod tests;

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use codex::app_server::AppServerConfig;
use file_store::uploads::UploadId;
use harness::HarnessConfiguration;
#[cfg(feature = "testing")]
use machine::TestingCapabilityConfig;
use network_relay::{NetworkRelayConfig, SessionNetwork};

pub use codex_harness::CodexHarness;

/// Full configuration for an instance: its VM backend and enabled capabilities.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InstanceConfig {
    pub vm: VmConfig,
    pub capabilities: CapabilitiesConfig,
}

/// The backend and resources a client requests for a new instance.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum VmRequest {
    Qemu { resources: qemu::Resources },
    Firecracker { resources: firecracker::Resources },
}

/// Which VM backend an instance runs and the arguments needed to construct its
/// specification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum VmConfig {
    Qemu {
        image: PathBuf,
        resources: qemu::Resources,
    },
    Firecracker {
        image: PathBuf,
        resources: firecracker::Resources,
    },
}

/// Optional configuration for each capability that may be installed on an
/// instance. Guest tools aren't here because every instance has them.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CapabilitiesConfig {
    pub network_relay: Option<NetworkRelayConfig>,
    pub harness: Option<HarnessConfiguration>,
    pub codex_app_server: Option<AppServerConfig>,
    pub codex_exec_server: Option<ExecServerConfig>,
    #[cfg(feature = "testing")]
    pub testing: Option<TestingCapabilityConfig>,
}

impl CapabilitiesConfig {
    /// The session-wide assignments copied into this instance's relay.
    pub fn network(&self) -> Option<&SessionNetwork> {
        self.network_relay.as_ref()?.network.as_ref()
    }

    /// Copies the assignments without changing this guest's outbound permissions.
    /// A configured Codex agent needs both its own and its workspace's address.
    pub fn set_network(&mut self, instance: usize, network: &SessionNetwork) -> Option<()> {
        if let Some(server) = &mut self.codex_app_server {
            let harness = self.harness.as_ref().expect("A Codex agent has a harness");
            let [workspace] = harness.turn_listeners.as_slice() else {
                panic!("A Codex agent has one workspace");
            };
            network.addresses.get(&instance)?;
            server.exec_server = *network.addresses.get(&workspace.machine)?;
        }
        self.network_relay.get_or_insert_default().network = Some(network.clone());

        Some(())
    }
}

/// The workspace's optional tar.gz upload, needed only when creating the VM.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecServerConfig {
    pub workspace_archive: Option<UploadId>,
}
