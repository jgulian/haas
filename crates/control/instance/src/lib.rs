//! A managed VM instance.

#[cfg(test)]
mod tests;

mod instance;
mod manager;
mod running_instance;
mod state;

pub use self::instance::Instance;
pub use self::manager::manage;
pub use self::state::{InstanceState, LifecycleState};
pub use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
