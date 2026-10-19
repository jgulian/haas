//! Harnesses run unmodified in harness microVMs: `firecracker` boots one from the image that
//! `image/build.py` builds, `codex` speaks Codex's protocols, and `relay` serves what a harness
//! asks the harness manager for, such as its model calls. `contract` holds the log's
//! `event_data` types, and `event` the harness-neutral events a thread records. Start at
//! `firecracker`.
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the harness manager will be its first production caller"
    )
)]
pub(crate) mod codex;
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
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the harness manager will be its first production caller"
    )
)]
mod relay;

pub use event::{ContentKind, Event, TurnOutcome};

/// Where the harness binaries and images are, as `image/build.py` names them in its
/// `harness.json`: Firecracker, the guest kernel and a harness root filesystem, and Codex for
/// running it on the host.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the harness manager will be its first production caller"
    )
)]
#[derive(Clone, Debug, Deserialize)]
struct Assets {
    firecracker: PathBuf,
    kernel: PathBuf,
    rootfs: PathBuf,
    codex: PathBuf,
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the harness manager will be its first production caller"
    )
)]
impl Assets {
    /// Reads `manifest`, whose names are relative to its own directory.
    ///
    /// # Errors
    /// The manifest can't be read, or it isn't the JSON `build.py` writes.
    fn load(manifest: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(manifest).with_context(|| {
            format!(
                "read {}; run src/harness/image/build.py",
                manifest.display()
            )
        })?;
        let names: Self =
            serde_json::from_str(&text).with_context(|| format!("parse {}", manifest.display()))?;
        let directory = manifest
            .parent()
            .expect("a manifest path names a file in a directory");
        Ok(Self {
            firecracker: directory.join(names.firecracker),
            kernel: directory.join(names.kernel),
            rootfs: directory.join(names.rootfs),
            codex: directory.join(names.codex),
        })
    }

    /// The assets `build.py` built in this checkout.
    #[cfg(test)]
    fn built() -> Self {
        Self::load(&Path::new(env!("CARGO_MANIFEST_DIR")).join("target/harness/harness.json"))
            .unwrap()
    }
}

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
