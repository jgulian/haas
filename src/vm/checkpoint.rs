//! Checkpoint identity shared by every backend: which slot, what kind, which generation.
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

/// One of a VM's two checkpoint slots; the database records which one is current.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointSlot {
    One,
    Two,
}

impl CheckpointSlot {
    pub(crate) fn other(self) -> Self {
        match self {
            Self::One => Self::Two,
            Self::Two => Self::One,
        }
    }

    pub(super) fn directory(self) -> &'static str {
        match self {
            Self::One => "alt_one",
            Self::Two => "alt_two",
        }
    }

    pub(crate) fn as_sql(self) -> i64 {
        match self {
            Self::One => 1,
            Self::Two => 2,
        }
    }

    pub(crate) fn from_sql(value: i64) -> Result<Self> {
        match value {
            1 => Ok(Self::One),
            2 => Ok(Self::Two),
            other => bail!("Invalid checkpoint slot: {other}"),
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

impl CheckpointKind {
    pub(crate) fn as_sql(self) -> &'static str {
        match self {
            Self::Persist => "persist",
            Self::Hibernate => "hibernate",
        }
    }

    pub(crate) fn from_sql(value: &str) -> Result<Self> {
        match value {
            "persist" => Ok(Self::Persist),
            "hibernate" => Ok(Self::Hibernate),
            other => bail!("Invalid checkpoint kind: {other}"),
        }
    }
}

/// The backend-neutral part of a slot's manifest; backends flatten it into their own manifest.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CheckpointHeader {
    pub(crate) kind: CheckpointKind,
    pub(crate) generation: u64,
}
