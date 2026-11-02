use std::path::Path;

use bytes::Bytes;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::domain::HaasDomainFault;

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

    pub(super) async fn instance_info(&self) -> Result<InstanceInfo, HaasDomainFault> {
        let info = self.send(Method::GET, "/", None).await?;

        Ok(serde_json::from_slice(&info).expect("Firecracker's instance info is JSON"))
    }

    pub(super) async fn set_state(&self, state: VmState) -> Result<(), HaasDomainFault> {
        self.send(Method::PATCH, "/vm", Some(json!({ "state": state })))
            .await?;

        Ok(())
    }

    pub(super) async fn create_snapshot(
        &self,
        snapshot: &Path,
        memory: &Path,
    ) -> Result<(), HaasDomainFault> {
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
    ) -> Result<Bytes, HaasDomainFault> {
        let failed = |error: String| HaasDomainFault::Firecracker {
            request: format!("{method} {path}"),
            error,
        };
        let mut request = self
            .client
            .request(method.clone(), format!("http://localhost{path}"));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .await
            .map_err(|error| failed(error.to_string()))?;
        let status = response.status();
        let content = response
            .bytes()
            .await
            .map_err(|error| failed(error.to_string()))?;
        if !status.is_success() {
            return Err(failed(String::from_utf8_lossy(&content).into_owned()));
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
