//! The guest's HTTP requests, which `harness.py` passes on over the `harness`
//! channel, and the host's answers to them.

use std::future::Future;

use reqwest::Client;
use rmpv::Value;
use serde::{Deserialize, Serialize};

use super::config::HarnessConfiguration;
use super::mcp::{self, MCP_PATH};
use super::model::{self, MODEL_PATH};
use crate::ModelTranslator;
use domain::Fault;

/// An HTTP request a program in the guest sent `harness.py`, without the ID
/// `harness.py` waits for its answer under.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct GuestRequest {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    #[serde(with = "serde_bytes")]
    body: Vec<u8>,
}

/// The host's answer to a [`GuestRequest`]: an HTTP status, headers and body.
#[derive(Serialize, Deserialize)]
pub(super) struct GuestAnswer {
    pub(super) status: u16,
    pub(super) headers: Vec<(String, String)>,
    #[serde(with = "serde_bytes")]
    pub(super) body: Vec<u8>,
}

impl GuestRequest {
    /// Reads `message` as `harness.py` sends it: the ID it waits for the answer
    /// under, and the request.
    pub(super) fn parse(message: &Value) -> Result<(u64, GuestRequest), Fault> {
        let invalid = || Fault::Guest("harness: A message that isn't an HTTP request");
        let id = message["id"].as_u64().ok_or_else(invalid)?;
        let method = message["method"].as_str().ok_or_else(invalid)?.to_owned();
        let path = message["path"].as_str().ok_or_else(invalid)?.to_owned();
        let headers = message["headers"]
            .as_array()
            .ok_or_else(invalid)?
            .iter()
            .map(|pair| {
                let pair = pair.as_array().ok_or_else(invalid)?;
                if pair.len() != 2 {
                    return Err(invalid());
                }
                let name = pair[0].as_str().ok_or_else(invalid)?.to_owned();
                let value = pair[1].as_str().ok_or_else(invalid)?.to_owned();
                Ok((name, value))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let body = message["body"].as_slice().ok_or_else(invalid)?.to_vec();

        Ok((
            id,
            GuestRequest {
                method,
                path,
                headers,
                body,
            },
        ))
    }

    /// The future that answers this request with `client` as `config` says: a
    /// request under [`MCP_PATH`] goes to its MCP server
    /// ([`mcp::handle_request`]), one under [`MODEL_PATH`] to
    /// the model ([`model::handle_request`]), which can give why its call
    /// failed instead of an answer, and any other is answered 404.
    /// Reading a model call through `T` fails here, before anything is sent.
    pub(super) fn answer<T: ModelTranslator>(
        &self,
        client: &Client,
        config: &HarnessConfiguration,
    ) -> Result<impl Future<Output = Result<GuestAnswer, String>> + Send + 'static, Fault> {
        let model_call = self
            .path
            .starts_with(MODEL_PATH)
            .then(|| {
                model::handle_request::<T>(
                    client.clone(),
                    config.model_request_handler.clone(),
                    &self.method,
                    &self.body,
                )
            })
            .transpose()?;
        let request = self.clone();
        let client = client.clone();
        let mcp_servers = config.mcp_servers.clone();

        Ok(async move {
            if let Some(model_call) = model_call {
                model_call.await
            } else if request.path.starts_with(MCP_PATH) {
                Ok(mcp::handle_request(
                    &client,
                    &mcp_servers,
                    &request.method,
                    &request.path,
                    &request.headers,
                    request.body,
                )
                .await)
            } else {
                Ok(GuestAnswer {
                    status: 404,
                    headers: Vec::new(),
                    body: Vec::new(),
                })
            }
        })
    }
}

impl GuestAnswer {
    /// This answer as `harness.py` reads it, for its request `id`.
    pub(super) fn encode(self, id: u64) -> Value {
        let headers = self
            .headers
            .into_iter()
            .map(|(name, value)| Value::Array(vec![Value::from(name), Value::from(value)]))
            .collect();

        Value::Map(vec![
            (Value::from("id"), Value::from(id)),
            (Value::from("status"), Value::from(self.status)),
            (Value::from("headers"), Value::Array(headers)),
            (Value::from("body"), Value::Binary(self.body)),
        ])
    }
}
