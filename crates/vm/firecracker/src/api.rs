use std::path::Path;

use bytes::Bytes;
use futures_util::StreamExt;
use inotify::{Inotify, WatchMask};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::fs;

use domain::Fault;

const STARTED: &str = "API server started.";

pub(super) struct Api {
    client: reqwest::Client,
}

impl Api {
    pub(super) fn new(socket: &Path) -> Api {
        let client = reqwest::Client::builder()
            .unix_socket(socket)
            .build()
            .expect("A client for a Unix socket can be built");

        Api { client }
    }

    pub(super) async fn instance_info(&self) -> Result<InstanceInfo, Fault> {
        let info = self.send(Method::GET, "/", None).await?;

        Ok(serde_json::from_slice(&info).expect("Firecracker's instance info is JSON"))
    }

    pub(super) async fn set_state(&self, state: VmState) -> Result<(), Fault> {
        self.send(Method::PATCH, "/vm", Some(json!({ "state": state })))
            .await?;

        Ok(())
    }

    /// Writes the paused VM's state to the file `snapshot`, and the pages of
    /// its memory that changed since the last snapshot, or since it was booted
    /// or loaded, into the file `memory`, which holds the rest from then, or is
    /// empty the first time after a boot. Neither is synced to disk.
    pub(super) async fn create_snapshot(
        &self,
        snapshot: &Path,
        memory: &Path,
    ) -> Result<(), Fault> {
        let body = json!({
            "snapshot_type": "Diff",
            "snapshot_path": snapshot,
            "mem_file_path": memory,
            "sync_snapshot_files": false,
        });
        self.send(Method::PUT, "/snapshot/create", Some(body))
            .await?;

        Ok(())
    }

    pub(super) async fn load_snapshot(&self, snapshot: &Path, memory: &Path) -> Result<(), Fault> {
        let body = json!({
            "snapshot_path": snapshot,
            "mem_backend": { "backend_type": "File", "backend_path": memory },
            "track_dirty_pages": true,
        });
        self.send(Method::PUT, "/snapshot/load", Some(body)).await?;

        Ok(())
    }

    async fn send(&self, method: Method, path: &str, body: Option<Value>) -> Result<Bytes, Fault> {
        let mut request = self
            .client
            .request(method, format!("http://localhost{path}"));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .await
            .map_err(|_| Fault::Domain("Firecracker API: The request failed"))?;
        let status = response.status();
        let content = response
            .bytes()
            .await
            .map_err(|_| Fault::Domain("Firecracker API: The response broke"))?;
        if !status.is_success() {
            return Err(Fault::Domain("Firecracker API: The request was refused"));
        }

        Ok(content)
    }
}

pub(super) async fn wait_until_started(log: &Path) {
    let inotify = Inotify::init().expect("inotify can be set up");
    inotify
        .watches()
        .add(log, WatchMask::MODIFY)
        .expect("Firecracker's log can be watched");
    let mut writes = inotify
        .into_event_stream([0; 1024])
        .expect("inotify's events can be waited on");

    loop {
        let logged = fs::read_to_string(log)
            .await
            .expect("Firecracker's log can be read");
        if logged.contains(STARTED) {
            return;
        }

        writes.next().await;
    }
}

#[derive(Deserialize)]
pub(super) struct InstanceInfo {
    pub(super) state: String,
}

#[derive(Serialize)]
pub(super) enum VmState {
    Paused,
    Resumed,
}
