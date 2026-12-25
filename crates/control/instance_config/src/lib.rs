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

/// The backend and resources a client requests for a new instance, with the
/// upload its disk is made with, if any.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum VmRequest {
    Qemu {
        resources: qemu::Resources,
        #[serde(default)]
        upload: Option<DiskUpload>,
    },
    Firecracker {
        resources: firecracker::Resources,
        #[serde(default)]
        upload: Option<DiskUpload>,
    },
}

/// Which VM backend an instance runs and the arguments needed to construct its
/// specification, with the upload its disk is made with, if any.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum VmConfig {
    Qemu {
        image: PathBuf,
        resources: qemu::Resources,
        upload: Option<DiskUpload>,
    },
    Firecracker {
        image: PathBuf,
        resources: firecracker::Resources,
        upload: Option<DiskUpload>,
    },
}

/// An upload a VM's disk is made with when the VM is created, before it first
/// boots. Nothing else reads it: a restored VM's disk is its save's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiskUpload {
    /// A tar.gz whose files go in the workspace, `/workspace`, on top of the
    /// image's root.
    WorkspaceArchive(UploadId),
    /// An OCI image whose root is the disk's in place of the image's, with
    /// haas's files on top. Only the image's kernel is used.
    OciImage(UploadId),
}

impl DiskUpload {
    pub fn id(self) -> UploadId {
        match self {
            DiskUpload::WorkspaceArchive(id) | DiskUpload::OciImage(id) => id,
        }
    }
}

/// Configuration for the network relay, which every instance has, and for each
/// capability that may be installed on an instance. Guest tools aren't here
/// because every instance has them and there's nothing to configure.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CapabilitiesConfig {
    pub network_relay: NetworkRelayConfig,
    pub harness: Option<HarnessConfiguration>,
    pub codex_app_server: Option<AppServerConfig>,
    /// Whether the instance runs a Codex exec server, its agent's workspace.
    pub codex_exec_server: bool,
    #[cfg(feature = "testing")]
    pub testing: Option<TestingCapabilityConfig>,
}

impl CapabilitiesConfig {
    /// The session-wide assignments copied into this instance's relay.
    pub fn network(&self) -> Option<&SessionNetwork> {
        self.network_relay.network.as_ref()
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
        self.network_relay.network = Some(network.clone());

        Some(())
    }
}
