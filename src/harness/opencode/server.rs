//! The patched OpenCode server process one harness runs, configured to send model calls to the
//! gateway and to load the thread plugin.

use std::{path::PathBuf, process::Stdio};

use serde_json::json;
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    task::JoinHandle,
    time::timeout,
};

use super::{OpenCodeHarnessConfig, PROVIDER, TEMPLATE_MODEL};
use crate::timing::OPENCODE_START_TIMEOUT;

pub(super) struct Server {
    // Tokio terminates the process when this owned handle is dropped.
    _process: Child,
    output: JoinHandle<()>,
    pub(super) url: String,
    directory: TempDir,
}

impl Server {
    pub(super) async fn start(config: &OpenCodeHarnessConfig, gateway: &str) -> Result<Self, ()> {
        let binary = tokio::fs::canonicalize(&config.binary)
            .await
            .map_err(|error| tracing::error!("Find the OpenCode executable: {error}"))?;
        let plugin = tokio::fs::canonicalize(&config.plugin)
            .await
            .map_err(|error| tracing::error!("Find the thread plugin: {error}"))?;
        let plugin = reqwest::Url::from_file_path(plugin)
            .map_err(|_| tracing::error!("Invalid thread plugin path"))?;
        let directory = TempDir::new()
            .map_err(|error| tracing::error!("Create OpenCode's directory: {error}"))?;
        for child in ["work", "home", "data", "config", "state"] {
            std::fs::create_dir(directory.path().join(child))
                .map_err(|error| tracing::error!("Create OpenCode's {child} directory: {error}"))?;
        }

        let opencode = json!({
            "autoupdate": false,
            "share": "disabled",
            "snapshot": false,
            // Full autonomy: nothing ever waits for approval, including the repeated-call check.
            "permission": { "*": "allow", "doom_loop": "allow", "external_directory": "allow" },
            "enabled_providers": [PROVIDER],
            "model": format!("{PROVIDER}/{TEMPLATE_MODEL}"),
            "small_model": format!("{PROVIDER}/{TEMPLATE_MODEL}"),
            "provider": { PROVIDER: {
                "npm": "@ai-sdk/openai",
                "name": "HaaS",
                // `anyModel` (from the patch) serves each thread's model name with these settings.
                // A held model call can outlast any fixed header timeout.
                "options": {
                    "baseURL": gateway,
                    "apiKey": config.api_key.as_deref().unwrap_or("haas"),
                    "headerTimeout": false,
                    "anyModel": true,
                },
                "models": { TEMPLATE_MODEL: {
                    "limit": { "context": config.context_limit, "output": config.output_limit },
                }},
            }},
            "plugin": [plugin.to_string()],
        });

        let mut process = Command::new(binary)
            .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
            .current_dir(directory.path().join("work"))
            .env("OPENCODE_CONFIG_CONTENT", opencode.to_string())
            .env("OPENCODE_DISABLE_MODELS_FETCH", "1")
            // OpenCode also discovers skills and instructions under the home directory, such as
            // `~/.claude/skills`; nothing of the host user's may reach a thread's prompt.
            .env("HOME", directory.path().join("home"))
            .env("XDG_DATA_HOME", directory.path().join("data"))
            .env("XDG_CONFIG_HOME", directory.path().join("config"))
            .env("XDG_STATE_HOME", directory.path().join("state"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| tracing::error!("Launch OpenCode: {error}"))?;
        let stdout = process.stdout.take().ok_or(())?;
        let mut lines = BufReader::new(stdout).lines();
        let url = timeout(OPENCODE_START_TIMEOUT, async {
            loop {
                let line = lines.next_line().await.ok().flatten()?;
                tracing::info!(target: "opencode", "{line}");
                if let Some(port) =
                    line.strip_prefix("opencode server listening on http://127.0.0.1:")
                {
                    return Some(format!("http://127.0.0.1:{}", port.trim()));
                }
            }
        })
        .await
        .ok()
        .flatten()
        .ok_or_else(|| tracing::error!("OpenCode did not announce its listener"))?;
        // Drain later output so the child cannot block on a full pipe.
        let output = tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::info!(target: "opencode", "{line}");
            }
        });

        Ok(Self {
            _process: process,
            output,
            url,
            directory,
        })
    }

    pub(super) fn work(&self) -> PathBuf {
        self.directory.path().join("work")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.output.abort();
    }
}
