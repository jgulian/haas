mod add_instance;
mod add_session;
mod delete_instance;
mod end_lease;
mod freeze_session;
mod has_active_lease;
mod listen_for_free_leases;
mod reconfigure_instances;
mod renew_lease;
mod take_lease;
mod unfreeze_session;

use std::time::Duration;

use instance_config::{InstanceConfig, VmConfig};
use machine::SessionInstance;
use sqlx::Type;

pub(crate) use add_instance::add_instance;
pub(crate) use add_session::add_session;
pub(crate) use delete_instance::delete_instance;
pub(crate) use end_lease::end_lease;
pub(crate) use freeze_session::{freeze_session, revoke_session};
pub(crate) use has_active_lease::has_active_lease;
pub(crate) use listen_for_free_leases::listen_for_free_leases;
pub use reconfigure_instances::ReconfigureError;
pub(crate) use reconfigure_instances::reconfigure_instances;
pub(crate) use renew_lease::renew_lease;
pub(crate) use take_lease::take_lease;
pub(crate) use unfreeze_session::unfreeze_session;

const NOTIFY_FREE_LEASE: &str = "SELECT pg_notify('free_lease', '')";

pub(crate) const LEASE_DURATION: Duration = Duration::from_secs(3 * 60);

#[derive(Debug, PartialEq, Eq)]
pub enum SessionError {
    NotFound,
    NotFrozen,
    NotUnfrozen,
    Faulted,
    /// A remaining agent needs the deleted workspace's address.
    InvalidNetwork,
    /// Removing an address would invalidate the saved interfaces.
    SavedNetwork,
}

#[derive(Debug, PartialEq)]
pub(crate) enum EndReason {
    Frozen,
    Restored,
    CouldNotStart(String),
    Faulted(String),
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "instance_kind", rename_all = "lowercase")]
pub(crate) enum InstanceKind {
    Qemu,
    Firecracker,
}

impl InstanceKind {
    pub(crate) fn from_config(config: &InstanceConfig) -> InstanceKind {
        match config.vm {
            VmConfig::Qemu { .. } => InstanceKind::Qemu,
            VmConfig::Firecracker { .. } => InstanceKind::Firecracker,
        }
    }
}

pub(crate) struct TakenLease {
    pub(crate) instance: SessionInstance,
    pub(crate) kind: InstanceKind,
    pub(crate) fence: i64,
    /// The session's barrier when the lease was taken, which the instance
    /// reaches by starting.
    pub(crate) barrier: i64,
}
