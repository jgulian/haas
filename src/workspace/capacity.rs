//! What this host has left to give the workspaces it holds. The service loop owns one
//! [`Capacity`], reserving from it on each claim and returning to it when the holder ends.

#[cfg(test)]
mod tests;

use crate::{
    database::{WorkspaceRecord, WorkspaceState},
    vm::Resources,
};

/// The CPUs and memory not reserved by a held workspace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Capacity {
    cpus: u16,
    memory_mib: u32,
}

impl Capacity {
    pub(super) fn new(cpus: u16, memory_mib: u32) -> Self {
        Self { cpus, memory_mib }
    }

    /// Whether this host has room to hold `workspace`. No host passes GPUs through yet, so one
    /// whose VM asks for a GPU is never admitted.
    pub(super) fn admits(&self, workspace: &WorkspaceRecord) -> bool {
        Self::need(workspace).is_none_or(|need| {
            workspace.device_config.gpu.is_none()
                && need.cpus.get() <= self.cpus
                && need.memory_mib.get() <= self.memory_mib
        })
    }

    /// Reserves what holding `workspace` takes, and returns it to [`Self::release`] later.
    ///
    /// # Assumptions
    /// - [`Self::admits`] accepted `workspace` and nothing was reserved since.
    pub(super) fn reserve(&mut self, workspace: &WorkspaceRecord) -> Option<Resources> {
        let need = Self::need(workspace)?;
        self.cpus = self
            .cpus
            .checked_sub(need.cpus.get())
            .expect("A claimed workspace's CPUs fit what was free");
        self.memory_mib = self
            .memory_mib
            .checked_sub(need.memory_mib.get())
            .expect("A claimed workspace's memory fits what was free");

        Some(need)
    }

    /// Returns what [`Self::reserve`] took.
    pub(super) fn release(&mut self, reserved: Resources) {
        self.cpus += reserved.cpus.get();
        self.memory_mib += reserved.memory_mib.get();
    }

    /// What holding `workspace` takes: its VM's size, or nothing for a dead one, whose holder
    /// only cleans up and never starts its VM.
    fn need(workspace: &WorkspaceRecord) -> Option<Resources> {
        (workspace.state != WorkspaceState::Dead).then_some(workspace.device_config.resources)
    }
}
