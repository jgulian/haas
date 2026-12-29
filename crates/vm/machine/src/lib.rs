//! A VM with capabilities: what its guest offers the host.

#[cfg(test)]
mod tests;

mod background_tasks;
mod capability;
mod checkpoint_requests;
mod control;
mod coordinator;
mod machine;
mod machine_save;
#[cfg(feature = "testing")]
mod testing_capability;
#[cfg(feature = "testing")]
mod testing_coordinator;

pub use self::capability::{Capability, CapabilityEvent};
pub use self::control::{
    CapabilityAddress, CapabilityMessage, Control, DriveGuard, SessionInstance, VmStateChange,
};
pub use self::coordinator::Coordinator;
pub use self::machine::Machine;
pub use self::machine_save::MachineSave;
#[cfg(feature = "testing")]
pub use self::testing_capability::{TestingAction, TestingCapability, TestingCapabilityConfig};
#[cfg(feature = "testing")]
pub use self::testing_coordinator::TestingCoordinator;
