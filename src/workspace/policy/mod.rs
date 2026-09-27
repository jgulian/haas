mod refcount;

use std::collections::HashMap;

use anyhow::Result;

use super::WorkspaceHint;

pub use refcount::RefCountedTurnPolicy;

/// A workspace's current VM residency, without exposing its VM handle or lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceResidency {
    Resident,
    Hibernated,
}

/// The only workspace detail a residency policy can inspect.
pub trait WorkspaceResidencySource {
    fn residency(&self) -> WorkspaceResidency;
}

/// A policy-selected transition. The manager performs it and owns all VM I/O.
/// Multiple actions run in order; earlier actions are not undone if one fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResidencyAction {
    Resume { workspace_id: String },
    Persist { workspace_id: String },
    Hibernate { workspace_id: String },
}

/// Records a hint and selects actions using the current workspace residencies.
/// The manager serializes hints, applies the actions, and returns action errors.
pub trait WorkspaceResidencyPolicy: Send + 'static {
    fn on_hint<W: WorkspaceResidencySource>(
        &mut self,
        workspace_id: &str,
        hint: WorkspaceHint,
        workspaces: &HashMap<String, W>,
    ) -> Result<Vec<ResidencyAction>>;

    fn forget(&mut self, workspace_id: &str);
}
