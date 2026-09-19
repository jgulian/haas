use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use crate::{database::Database, workspace::manager::WorkspaceManager};
use axum::Router;

use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    task::JoinHandle,
    time::timeout,
};

use super::manager::{HarnessManager, RawEventStream, ThreadId};
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;

pub mod api;

mod events;

mod sse;

pub struct OpenCode {
    // Tokio terminates the process when this owned handle is dropped.
    _process: Child,
    output: JoinHandle<()>,
    server_url: String,
    client: Client,
}

/// OpenCode runtime settings. The outer application owns service_url's listener.
pub struct OpenCodeConfig {
    pub binary: PathBuf,
    pub directory: PathBuf,
    pub plugin: PathBuf,
    pub service_url: reqwest::Url,
}

#[derive(Deserialize)]
struct CreatedSession {
    id: String,
}

impl OpenCode {
    /// Launch the harness and register its routes on the caller's application.
    pub async fn new<W: WorkspaceManager + ?Sized + 'static>(
        config: OpenCodeConfig,
        app: &mut Router,
        database: Database,
        workspaces: Arc<W>,
    ) -> Result<Self> {
        let plugin = tokio::fs::canonicalize(&config.plugin)
            .await
            .context("Find the HaaS plugin bundle")?;
        let harness = Self::spawn(
            &config.binary,
            &config.directory,
            plugin,
            config.service_url,
        )
        .await?;

        *app = std::mem::take(app).merge(api::router(database, workspaces));
        Ok(harness)
    }

    async fn spawn(
        binary: impl AsRef<Path>,
        directory: impl AsRef<Path>,
        plugin: PathBuf,
        service_url: reqwest::Url,
    ) -> Result<Self> {
        let binary = tokio::fs::canonicalize(binary)
            .await
            .context("Find the OpenCode executable")?;
        let mut command = Command::new(binary);

        let plugin = reqwest::Url::from_file_path(plugin)
            .map_err(|_| anyhow::anyhow!("Invalid plugin path"))?;

        command.env(
            "HAAS_COORDINATOR_URL",
            service_url.as_str().trim_end_matches('/'),
        );

        // Merge with any caller-supplied inline configuration, including provider settings.
        let mut config: serde_json::Value = match std::env::var("OPENCODE_CONFIG_CONTENT") {
            Ok(config) => serde_json::from_str(&config).context("Parse OpenCode inline config")?,
            Err(_) => json!({}),
        };
        let config = config
            .as_object_mut()
            .context("OpenCode config must be an object")?;
        let plugins = config
            .entry("plugin")
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .context("OpenCode plugins must be an array")?;
        let plugin_url = plugin.to_string();
        let mut options = plugins
            .iter()
            .find(|entry| {
                entry.get(0).and_then(serde_json::Value::as_str) == Some(plugin_url.as_str())
            })
            .and_then(|entry| entry.get(1))
            .and_then(serde_json::Value::as_object)
            .cloned()
            .unwrap_or_default();
        options
            .entry("harnessTools")
            .or_insert_with(|| json!(["todowrite"]));

        // Replace our entry without dropping caller-supplied plugin options.
        plugins.retain(|entry| {
            entry.as_str() != Some(plugin_url.as_str())
                && entry.get(0).and_then(serde_json::Value::as_str) != Some(plugin_url.as_str())
        });
        plugins.push(json!([plugin_url, options]));

        let permissions = config.entry("permission").or_insert_with(|| json!({}));

        if permissions.is_string() {
            *permissions = json!({"*": permissions.clone()});
        }

        permissions
            .as_object_mut()
            .context("OpenCode permissions must be an object or string")?
            .insert("task".into(), json!("deny"));

        command.env("OPENCODE_CONFIG_CONTENT", serde_json::to_string(&config)?);

        let mut process = command
            .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
            .current_dir(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .context("Launch OpenCode")?;

        let stdout = process
            .stdout
            .take()
            .context("OpenCode stdout is missing")?;
        let mut lines = BufReader::new(stdout).lines();
        let ready = timeout(Duration::from_secs(60), async {
            loop {
                let line = lines
                    .next_line()
                    .await?
                    .context("OpenCode exited before announcing its listener")?;
                println!("{line}");

                if let Some(port) =
                    line.strip_prefix("opencode server listening on http://127.0.0.1:")
                {
                    let port: u16 = port.trim().parse().context("Invalid OpenCode port")?;
                    anyhow::ensure!(port != 0, "OpenCode announced an unbound port");
                    return Ok(format!("http://127.0.0.1:{port}"));
                }
            }
        })
        .await
        .context("OpenCode startup timed out")
        .and_then(|result| result);

        let server_url = match ready {
            Ok(url) => url,
            Err(error) => {
                let _ = process.kill().await;
                return Err(error);
            }
        };

        // Drain subsequent output so the child cannot block on a full pipe.
        let output = tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                println!("{line}");
            }
        });

        Ok(Self {
            _process: process,
            output,
            server_url,
            client: Client::builder()
                .no_proxy()
                .connect_timeout(Duration::from_secs(10))
                .build()?,
        })
    }

    pub fn server_url(&self) -> &str {
        &self.server_url
    }
}

impl Drop for OpenCode {
    fn drop(&mut self) {
        self.output.abort();
    }
}

#[async_trait]
impl HarnessManager for OpenCode {
    async fn start_thread(&self) -> Result<ThreadId> {
        let created: CreatedSession = self
            .client
            .post(format!("{}/session", self.server_url))
            .timeout(Duration::from_secs(30))
            .json(&json!({}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(created.id)
    }

    async fn bind_session(&self, thread_id: &str, session_id: &str) -> Result<()> {
        self.client
            .patch(self.thread_url(thread_id)?)
            .timeout(Duration::from_secs(30))
            .json(&json!({"metadata": {"haas_session_id": session_id}}))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    async fn stop_thread(&self, thread_id: &str) -> Result<()> {
        let url = self.thread_url(thread_id)?;
        let response = self
            .client
            .post(format!("{url}/abort"))
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        response.error_for_status()?;
        let response = self
            .client
            .delete(url)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
    }

    async fn send(&self, thread_id: &str, message: &str) -> Result<()> {
        let url = self.thread_url(thread_id)?;
        self.client
            .post(format!("{url}/prompt_async"))
            .timeout(Duration::from_secs(30))
            .json(&json!({"parts": [{"type": "text", "text": message}]}))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    fn decoder(&self, thread_id: &str) -> Box<dyn super::manager::EventDecoder> {
        events::decoder(thread_id)
    }

    async fn events(&self, thread_id: &str) -> Result<RawEventStream> {
        // Check existence before opening a subscription that would otherwise wait forever.
        self.client
            .get(self.thread_url(thread_id)?)
            .timeout(Duration::from_secs(30))
            .send()
            .await?
            .error_for_status()?;
        events::subscribe(&self.client, &self.server_url, thread_id).await
    }
}

impl OpenCode {
    fn thread_url(&self, id: &str) -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(&self.server_url)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("Invalid OpenCode URL"))?
            .extend(["session", id]);
        Ok(url)
    }
}
