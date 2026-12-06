use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use codex::{app_server::AppServerConfig, exec_server::ExecServerConfig};
use guest_tools::GuestToolsConfig;
use harness::HarnessConfiguration;
#[cfg(feature = "testing")]
use machine::TestingCapabilityConfig;
use network_relay::NetworkRelayConfig;
use qemu::Resources;

/// Full configuration for an instance: its VM backend and enabled capabilities.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InstanceConfig {
    pub vm: VmConfig,
    pub capabilities: CapabilitiesConfig,
}

/// Which VM backend an instance runs and the arguments needed to construct its specification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum VmConfig {
    Qemu {
        image: PathBuf,
        resources: Resources,
    },
    Firecracker {
        image: PathBuf,
    },
}

/// Optional configuration for each capability that may be installed on an instance.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CapabilitiesConfig {
    pub guest_tools: Option<GuestToolsConfig>,
    pub network_relay: Option<NetworkRelayConfig>,
    pub harness: Option<HarnessConfiguration>,
    pub codex_app_server: Option<AppServerConfig>,
    pub codex_exec_server: Option<ExecServerConfig>,
    #[cfg(feature = "testing")]
    pub testing: Option<TestingCapabilityConfig>,
}
