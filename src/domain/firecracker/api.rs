use std::path::Path;

use bytes::Bytes;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::domain::DomainFault;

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

    pub(super) async fn instance_info(&self) -> Result<InstanceInfo, DomainFault> {
        let info = self.send(Method::GET, "/", None).await?;

        Ok(serde_json::from_slice(&info).expect("Firecracker's instance info is JSON"))
    }

    pub(super) async fn set_state(&self, state: VmState) -> Result<(), DomainFault> {
        self.send(Method::PATCH, "/vm", Some(json!({ "state": state })))
            .await?;

        Ok(())
    }

    pub(super) async fn send_ctrl_alt_del(&self) -> Result<(), DomainFault> {
        let body = json!({ "action_type": "SendCtrlAltDel" });
        self.send(Method::PUT, "/actions", Some(body)).await?;

        Ok(())
    }

    pub(super) async fn create_snapshot(
        &self,
        snapshot: &Path,
        memory: &Path,
    ) -> Result<(), DomainFault> {
        let body = json!({
            "snapshot_type": "Full",
            "snapshot_path": snapshot,
            "mem_file_path": memory,
        });
        self.send(Method::PUT, "/snapshot/create", Some(body))
            .await?;

        Ok(())
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Bytes, DomainFault> {
        let mut request = self
            .client
            .request(method.clone(), format!("http://localhost{path}"));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.map_err(|error| {
            DomainFault(format!(
                "Firecracker API {method} {path}: The request failed: {error}"
            ))
        })?;
        let status = response.status();
        let content = response.bytes().await.map_err(|error| {
            DomainFault(format!(
                "Firecracker API {method} {path}: The response broke: {error}"
            ))
        })?;
        if !status.is_success() {
            return Err(DomainFault(format!(
                "Firecracker API {method} {path}: The request was refused: {}",
                String::from_utf8_lossy(&content)
            )));
        }

        Ok(content)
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
