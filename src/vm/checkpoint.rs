//! Checkpoint identity shared by every backend: which slot, what kind, which generation.
use serde::{Deserialize, Serialize};

/// One of a VM's two checkpoint slots; the database records which one is current.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointSlot {
    One,
    Two,
}

impl CheckpointSlot {
    pub(super) fn directory(self) -> &'static str {
        match self {
            Self::One => "alt_one",
            Self::Two => "alt_two",
        }
    }
}

/// `Persist` keeps the VM running, crash-consistent; `Hibernate` stops it with flat, clean disks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointKind {
    Persist,
    Hibernate,
}

/// The backend-neutral part of a slot's manifest; backends flatten it into their own manifest.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CheckpointHeader {
    pub(crate) kind: CheckpointKind,
    pub(crate) generation: u64,
}
