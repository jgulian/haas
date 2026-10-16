//! The Codex release the harness is pinned to (`third_party/codex/release.json`): the version
//! check, Codex's own files and the codex-cli build fetched by setup, and the app-server's
//! settings. Codex's catalog is used as it ships, so each model gets its native tool mode:
//! classic tools, or code mode.
//!
//! # Deviations
//! Tools HaaS can't serve are not offered, so models see fewer tools than native Codex gives
//! them; [`DISABLED_FEATURES`] and the `web_search` setting in [`app_server_args`] list each
//! one and why.

#[cfg(test)]
mod tests;

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use codex_protocol::openai_models::ModelInfo;
use serde_json::Value;
use tokio::process::Command;

/// The Codex release the harness is built and tested against; its one authoritative copy is
/// `third_party/codex/release.json`.
const RELEASE: &str = include_str!("../../../third_party/codex/release.json");

/// Codex features the harness turns off, so their tools are never offered (checked against
/// codex-cli 0.159.0). Each is a recorded deviation from native Codex.
const DISABLED_FEATURES: &[&str] = &[
    // `get_goal`, `create_goal` and `update_goal` track a goal and its token budget. Not
    // offered: Codex keeps that state in its own thread, outside the history HaaS rebuilds for
    // each model request, and drives turns from it.
    "goals",
];

/// The context window of the metadata Codex gives a model outside its catalog
/// (`model_info_from_slug`, codex-cli 0.159.0).
const FALLBACK_CONTEXT_WINDOW: i64 = 272_000;

/// Codex's own files the harness reads, fetched unmodified from the tag `release.json` pins
/// (`third_party/codex/fetch.py`).
pub(super) struct Upstream {
    pub(super) catalog: Value,
    pub(super) agent_names: Vec<String>,
}

/// The parsed `release.json`.
fn release() -> Value {
    serde_json::from_str(RELEASE).expect("the Codex release manifest is JSON")
}

/// Where setup fetched Codex's files: the `directory` `release.json` names, relative to `root`,
/// where setup ran.
fn directory(root: &Path) -> PathBuf {
    root.join(
        release()["directory"]
            .as_str()
            .expect("release.json names a directory"),
    )
}

/// The codex-cli build setup fetched for this platform (`third_party/codex/fetch.py`), at the
/// `binary` path `release.json` names under [`directory`].
pub(super) fn binary(root: &Path) -> PathBuf {
    directory(root).join(
        release()["binary"]["path"]
            .as_str()
            .expect("release.json names the binary's path"),
    )
}

impl Upstream {
    /// # Errors
    /// Fails when setup has not fetched a file, or it is not what Codex ships.
    pub(super) fn load(root: &Path) -> Result<Self, ()> {
        let directory = directory(root);
        let read = |name: &str| {
            let path = directory.join(name);
            std::fs::read_to_string(&path).map_err(|error| {
                tracing::error!("Read {}: {error}; run bun run setup", path.display())
            })
        };
        let catalog = serde_json::from_str(&read("models.json")?)
            .map_err(|error| tracing::error!("Codex's model catalog is not JSON: {error}"))?;
        let agent_names = read("agent_names.txt")?
            .lines()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
            .collect();
        Ok(Self {
            catalog,
            agent_names,
        })
    }

    /// The catalog entry for `model`, if Codex's catalog has one.
    pub(super) fn model(&self, model: &str) -> Option<&Value> {
        self.catalog["models"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| entry["slug"] == model)
    }

    /// The token count at which Codex compacts `model`'s history, by Codex's own
    /// `ModelInfo::auto_compact_token_limit`; `None` when Codex never compacts it. A model outside
    /// the catalog gets the context window of Codex's fallback metadata (`model_info_from_slug`).
    ///
    /// # Assumptions
    /// The catalog is Codex's own, so each entry is a `ModelInfo`.
    pub(super) fn compact_limit(&self, model: &str) -> Option<i64> {
        let Some(entry) = self.model(model) else {
            return Some(FALLBACK_CONTEXT_WINDOW * 9 / 10);
        };
        let info: ModelInfo = serde_json::from_value(entry.clone()).unwrap_or_else(|error| {
            panic!("Codex's catalog entry for {model} is a ModelInfo: {error}")
        });
        info.auto_compact_token_limit()
    }
}

/// Fail unless `binary` reports exactly the pinned release: the harness matches Codex's native
/// behavior only for that version.
///
/// # Errors
/// Fails when `binary` cannot run, or reports another version.
pub(super) async fn check_version(binary: &Path) -> Result<(), ()> {
    let expected = format!(
        "codex-cli {}",
        release()["version"]
            .as_str()
            .expect("release.json names a version")
    );
    let output = Command::new(binary)
        .arg("--version")
        .output()
        .await
        .map_err(|error| tracing::error!("Run {} --version: {error}", binary.display()))?;
    let reported = String::from_utf8_lossy(&output.stdout);
    if reported.trim() != expected {
        tracing::error!(
            "{} reports {:?}, but the Codex harness requires {expected}",
            binary.display(),
            reported.trim()
        );
        return Err(());
    }
    Ok(())
}

/// The app-server's command-line settings: model calls go to the gateway at `gateway`, with the
/// catalog at `catalog`, code mode reaches the code-mode host at `code_mode_host`, and every
/// Codex behavior the harness does not support is off. With `signed`, Codex signs each call
/// with the login in its `auth.json`, as it would for its own provider, so a harness can send
/// it on.
pub(super) fn app_server_args(
    gateway: &str,
    catalog: &Path,
    code_mode_host: &str,
    signed: bool,
) -> Vec<OsString> {
    let provider = format!(
        "model_providers.haas={{name=\"haas\", base_url=\"{}\", wire_api=\"responses\", \
         requires_openai_auth={signed}, request_max_retries=0, stream_max_retries=0, \
         stream_idle_timeout_ms=86400000}}",
        gateway
    );
    let mut args: Vec<OsString> = Vec::new();
    for setting in [
        "model_provider=\"haas\"".to_owned(),
        provider,
        format!(
            "model_catalog_json={}",
            toml_string(&catalog.to_string_lossy())
        ),
        // `web_search` lets the model search the web, run by the model provider. Not
        // supported yet: whoever answers model requests would have to run it.
        "web_search=\"disabled\"".into(),
        // Codex never runs a command itself; the workspace VM is the sandbox. Under `never`,
        // the harness refuses escalation requests as Codex would.
        "approval_policy=\"never\"".into(),
        "sandbox_mode=\"danger-full-access\"".into(),
        // Skills are instruction files on the machine running Codex, listed in the prompt
        // for the model to read. Not supported yet: they would have to live in the workspace.
        "skills.include_instructions=false".into(),
        "skills.bundled={enabled=false}".into(),
        // The permissions instructions describe Codex's sandbox and approvals, which don't
        // apply to the workspace VM.
        "include_permissions_instructions=false".into(),
        // Analytics report usage to OpenAI from the machine running Codex; HaaS sends none.
        "analytics.enabled=false".into(),
        // Unload a thread as soon as the harness lets go of it.
        "thread_unload_delay_secs=0".into(),
        // The login is a file, never the host's keyring.
        "cli_auth_credentials_store=\"file\"".into(),
    ] {
        args.extend(["-c".into(), setting.into()]);
    }
    for feature in DISABLED_FEATURES {
        args.extend(["--disable".into(), (*feature).into()]);
    }
    // Scripts never run in Codex: the host only lists the tools `exec` offers (`probe`).
    args.extend(["--code-mode-host".into(), code_mode_host.into()]);
    args
}

fn toml_string(value: &str) -> String {
    serde_json::to_string(value).expect("strings serialize")
}
