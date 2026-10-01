//! The Codex release the harness is pinned to (`third_party/codex/release.json`): the version
//! check, Codex's own files fetched by setup, the classic-mode catalog, and the app-server's
//! settings.

#[cfg(test)]
mod tests;

use std::{ffi::OsString, path::Path};

use serde_json::{Value, json};
use tokio::process::Command;

/// The Codex release the harness is built and tested against; its one authoritative copy is
/// `third_party/codex/release.json`.
const RELEASE: &str = include_str!("../../../third_party/codex/release.json");

/// Codex features the harness turns off (checked against codex-cli 0.159.0).
const DISABLED_FEATURES: &[&str] = &[
    // `view_image` shows the model an image file. Not supported: images in tool results are not
    // part of the workspace tools.
    "view_image",
    // `get_goal`, `create_goal` and `update_goal` track a goal and its token budget. Not
    // supported yet: their state lives outside the model-visible history our restore rebuilds.
    "goals",
];

/// Codex's own files the harness reads, fetched unmodified from the tag `release.json` pins
/// (`third_party/codex/fetch.py`).
pub(super) struct Upstream {
    pub(super) catalog: Value,
    pub(super) agent_names: Vec<String>,
}

impl Upstream {
    /// # Errors
    /// Fails when setup has not fetched a file, or it is not what Codex ships.
    pub(super) fn load(root: &Path) -> Result<Self, ()> {
        let release: Value =
            serde_json::from_str(RELEASE).expect("the Codex release manifest is JSON");
        let directory = root.join(release["directory"].as_str().unwrap_or_default());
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
}

/// Fail unless `binary` reports exactly the pinned release: the harness matches Codex's native
/// behavior only for that version.
///
/// # Errors
/// Fails when `binary` cannot run, or reports another version.
pub(super) async fn check_version(binary: &Path) -> Result<(), ()> {
    let release: Value = serde_json::from_str(RELEASE).expect("the Codex release manifest is JSON");
    let expected = format!(
        "codex-cli {}",
        release["version"].as_str().unwrap_or_default()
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

/// Codex's catalog with every model set to classic tools, as Codex itself gives `gpt-5.5`.
/// Natively, the other catalog models run in code mode: one JavaScript `exec` tool whose script
/// calls `exec_command`, `apply_patch` and the rest inside Codex, which the harness does not
/// support yet. Classic mode offers the same tools as separate calls instead.
pub(super) fn classic_catalog(catalog: &Value) -> Value {
    let mut catalog = catalog.clone();
    for model in catalog["models"].as_array_mut().into_iter().flatten() {
        // Classic function tools, sent in `tools` rather than an `additional_tools` input item.
        model["tool_mode"] = Value::Null;
        model["use_responses_lite"] = json!(false);
        // `tool_search` lets the model load deferred tools by name, answered inside Codex. Off,
        // so every tool is listed.
        model["supports_search_tool"] = json!(false);
        // Classic mode uses the multi-agent v1 tools, which follow the `multi_agent` feature, as
        // for `gpt-5.5`; the catalog's v2 belongs with code mode.
        model["multi_agent_version"] = Value::Null;
        // `clock.sleep` and `clock.curr_time` are internal tools, not supported yet. The catalog's
        // `send_user_message_async` (`request_user_input_async`) stays.
        let tools = model["experimental_supported_tools"].take();
        model["experimental_supported_tools"] = tools
            .as_array()
            .into_iter()
            .flatten()
            .filter(|tool| *tool != "clock")
            .cloned()
            .collect();
    }
    catalog
}

/// The app-server's command-line settings: model calls go to the gateway at `gateway`, with the
/// catalog at `catalog`, and every Codex behavior the harness does not support is off.
pub(super) fn app_server_args(gateway: &str, catalog: &Path) -> Vec<OsString> {
    let provider = format!(
        "model_providers.haas={{name=\"haas\", base_url=\"{}\", wire_api=\"responses\", \
         request_max_retries=0, stream_max_retries=0, stream_idle_timeout_ms=86400000}}",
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
    ] {
        args.extend(["-c".into(), setting.into()]);
    }
    for feature in DISABLED_FEATURES {
        args.extend(["--disable".into(), (*feature).into()]);
    }
    args
}

fn toml_string(value: &str) -> String {
    serde_json::to_string(value).expect("strings serialize")
}
