//! Harnesses run unmodified in harness microVMs: `firecracker` boots one from the image that
//! `image/build.py` builds. `contract` holds the log's `event_data` types, and `event` the
//! harness-neutral events a thread records. Start at `firecracker`.
use anyhow::{Result, bail};

pub mod contract;
mod event;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the harness manager will be its first production caller"
    )
)]
mod firecracker;

pub use event::{ContentKind, Event, TurnOutcome};

#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    utoipa::ToSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum HarnessType {
    #[default]
    Codex,
    Hermes,
}

impl HarnessType {
    pub(crate) fn as_sql(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Hermes => "hermes",
        }
    }

    pub(crate) fn from_sql(value: &str) -> Result<Self> {
        match value {
            "codex" => Ok(Self::Codex),
            "hermes" => Ok(Self::Hermes),
            other => bail!("Invalid harness type: {other}"),
        }
    }
}
