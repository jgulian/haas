use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    task::JoinHandle,
    time::timeout,
};

use super::manager::{HarnessManager, RawEventStream, ThreadId, ThreadOptions};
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

#[derive(Deserialize)]
struct OpenCodeSession {
    #[serde(default)]
    metadata: serde_json::Map<String, serde_json::Value>,
}

impl OpenCode {
    /// Launch the harness. The outer application registers its callback routes separately.
    pub async fn new(config: OpenCodeConfig) -> Result<Self> {
        let plugin = tokio::fs::canonicalize(&config.plugin)
            .await
            .context("Find the HaaS plugin bundle")?;
        Self::spawn(
            &config.binary,
            &config.directory,
            plugin,
            config.service_url,
        )
        .await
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
    async fn start_thread(&self, mut options: ThreadOptions) -> Result<ThreadId> {
        if matches!(options.model.as_deref(), Some("large" | "small")) {
            let config: serde_json::Value = self
                .client
                .get(format!("{}/config", self.server_url))
                .timeout(Duration::from_secs(30))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let key = if options.model.as_deref() == Some("large") {
                "model"
            } else {
                "small_model"
            };
            options.model = Some(
                config[key]
                    .as_str()
                    .context("Thread model is not configured")?
                    .to_owned(),
            );
        }
        if let Some(model) = &options.model {
            anyhow::ensure!(
                model
                    .split_once('/')
                    .is_some_and(|(provider, model)| !provider.is_empty() && !model.is_empty()),
                "Expected provider/model"
            );
        }

        let created: CreatedSession = self
            .client
            .post(format!("{}/session", self.server_url))
            .timeout(Duration::from_secs(30))
            .json(&json!({"metadata": {"haas_thread_options": options}}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(created.id)
    }

    async fn bind_session(&self, thread_id: &str, session_id: &str) -> Result<()> {
        let mut metadata = self.thread_metadata(thread_id).await?;
        metadata.insert("haas_session_id".into(), json!(session_id));
        self.client
            .patch(self.thread_url(thread_id)?)
            .timeout(Duration::from_secs(30))
            .json(&json!({"metadata": metadata}))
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
        let mut metadata = self.thread_metadata(thread_id).await?;
        let options: ThreadOptions = metadata
            .remove("haas_thread_options")
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let url = self.thread_url(thread_id)?;
        let mut body = json!({"parts": [{"type": "text", "text": message}]});
        if let Some(system) = options.system_prompt {
            body["system"] = json!(system);
        }
        if let Some(model) = options.model {
            let (provider, model) = model.split_once('/').context("Expected provider/model")?;
            body["model"] = json!({"providerID":provider,"modelID":model});
        }
        self.client
            .post(format!("{url}/prompt_async"))
            .timeout(Duration::from_secs(30))
            .json(&body)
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
    async fn thread_metadata(
        &self,
        id: &str,
    ) -> Result<serde_json::Map<String, serde_json::Value>> {
        let session: OpenCodeSession = self
            .client
            .get(self.thread_url(id)?)
            .timeout(Duration::from_secs(30))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(session.metadata)
    }

    fn thread_url(&self, id: &str) -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(&self.server_url)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("Invalid OpenCode URL"))?
            .extend(["session", id]);
        Ok(url)
    }
}
