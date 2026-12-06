mod add_instance;
mod add_session;
mod delete_instance;
mod end_lease;
mod listen_for_free_leases;
mod renew_lease;
mod take_lease;
mod unfreeze_session;

use std::time::Duration;

use instance_config::{InstanceConfig, VmConfig};
use sqlx::Type;

pub(crate) use add_instance::add_instance;
pub(crate) use add_session::add_session;
pub(crate) use delete_instance::delete_instance;
pub(crate) use end_lease::end_lease;
pub(crate) use listen_for_free_leases::listen_for_free_leases;
pub(crate) use renew_lease::renew_lease;
pub(crate) use take_lease::take_lease;
pub(crate) use unfreeze_session::unfreeze_session;

const NOTIFY_FREE_LEASE: &str = "SELECT pg_notify('free_lease', '')";

pub(crate) const LEASE_DURATION: Duration = Duration::from_secs(3 * 60);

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
    pub instance: i64,
    pub session: i64,
    pub kind: InstanceKind,
    pub fence: i64,
}
