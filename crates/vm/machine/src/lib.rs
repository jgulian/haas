//! A VM with capabilities: what its guest offers the host, each over channels
//! of its own.

#[cfg(test)]
mod tests;

mod capability;
mod control;
mod machine;
mod machine_save;
#[cfg(feature = "testing")]
mod testing_capability;

pub use self::capability::{Capability, CapabilityEvent};
pub use self::control::{
    CapabilityAddress, CapabilityMessage, CheckpointRequest, Control, DriveGuard, MessageTarget,
    SessionInstance, VmStateChange,
};
pub use self::machine::Machine;
pub use self::machine_save::MachineSave;
#[cfg(feature = "testing")]
pub use self::testing_capability::{TestingAction, TestingCapability, TestingCapabilityConfig};
