mod codex_harness;
mod exec_server_enabled;

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use codex::app_server::AppServerConfig;
use codex::exec_server::ExecServerConfig;
use harness::HarnessConfiguration;
#[cfg(feature = "testing")]
use machine::TestingCapabilityConfig;
use network_relay::NetworkRelayConfig;
use qemu::Resources;

pub use codex_harness::CodexHarness;

/// Full configuration for an instance: its VM backend and enabled capabilities.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InstanceConfig {
    pub vm: VmConfig,
    pub capabilities: CapabilitiesConfig,
}

/// Which VM backend an instance runs and the arguments needed to construct its
/// specification.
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

/// Optional configuration for each capability that may be installed on an
/// instance. Guest tools aren't here because every instance has them.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CapabilitiesConfig {
    pub network_relay: Option<NetworkRelayConfig>,
    pub harness: Option<HarnessConfiguration>,
    pub codex_app_server: Option<AppServerConfig>,
    #[serde(with = "exec_server_enabled", default)]
    pub codex_exec_server: Option<ExecServerConfig>,
    #[cfg(feature = "testing")]
    pub testing: Option<TestingCapabilityConfig>,
}
