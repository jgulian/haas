//! How a worker registers itself, like a device: what it can take on, and which of the free leases
//! it takes. In core, a worker takes whatever is free while it still has room.
//!
//! Note: A worker registers the room it was started with, not measured from the machine, so it can
//! take on more than it has. That's a non-guarantee.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WorkerKind {
    Workspace { memory_gbs: u64, cpus: u64 },
    Harness { slots: u64 },
}
