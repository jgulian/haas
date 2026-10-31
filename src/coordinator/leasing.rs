//! Taking, renewing and losing a worker's lease on one agent or one workspace, and which leases are
//! free to take.

/// One workspace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WorkspaceId(pub(crate) u64);

/// The right to run one workspace. Its fence stops a stale holder's writes.
pub(crate) struct Lease {
    pub(crate) fence: u64,
    pub(crate) workspace: WorkspaceRecord,
}

/// What a workspace was created with, and whether it has a recovery line yet.
pub(crate) struct WorkspaceRecord {
    /// The file store key of its source.
    pub(crate) source: String,
    pub(crate) setup_script: String,
    pub(crate) recovery_line: bool,
}

/// Taking and holding leases.
pub(crate) trait Leasing {
    /// Takes the lease with a higher fence, or `None` if another worker took it first.
    async fn take(&self, workspace: WorkspaceId) -> Option<Lease>;

    /// Renews the lease until a renewal or a fenced write finds a higher fence, then resolves.
    async fn lost(&self, lease: &Lease);
}
