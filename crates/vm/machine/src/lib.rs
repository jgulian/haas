//! A VM with capabilities: what its guest offers the host, each over channels of its own.

#[cfg(test)]
mod tests;

mod capability;
mod control;
mod machine;
mod machine_save;
#[cfg(feature = "testing")]
mod testing_capability;

#[cfg(feature = "testing")]
pub use self::testing_capability::{TestingAction, TestingCapability, TestingCapabilityConfig};
pub use self::{
    capability::Capability,
    control::{
        CapabilityAddress, CapabilityMessage, CheckpointRequest, Control, DriveGuard,
        MessageTarget, VmStateChange,
    },
    machine::Machine,
    machine_save::MachineSave,
};
