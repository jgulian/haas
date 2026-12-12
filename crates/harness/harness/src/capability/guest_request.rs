//! Answering the guest's HTTP requests, which `haas-harness-proxy` passes on
//! over the `harness` channel.

use std::future::Future;

use reqwest::Client;

use super::config::HarnessConfiguration;
use super::mcp::{self, MCP_PATH};
use super::model::{self, MODEL_PATH};
use crate::ModelTranslator;
use domain::Fault;
use haas_harness_proxy::{GuestAnswer, GuestRequest};

/// The future that answers `request` with `client` as `config` says: a request
/// under [`MCP_PATH`] goes to its MCP server ([`mcp::handle_request`]), one
/// under [`MODEL_PATH`] to the model ([`model::handle_request`]), which can
/// give why its call failed instead of an answer, and any other is answered
/// 404. Reading a model call through `T` fails here, before anything is sent.
pub(super) fn answer<T: ModelTranslator>(
    request: &GuestRequest,
    client: &Client,
    config: &HarnessConfiguration,
) -> Result<impl Future<Output = Result<GuestAnswer, String>> + Send + 'static, Fault> {
    let model_call = request
        .path
        .starts_with(MODEL_PATH)
        .then(|| {
            model::handle_request::<T>(
                client.clone(),
                config.model_request_handler.clone(),
                &request.method,
                &request.body,
            )
        })
        .transpose()?;
    let request = request.clone();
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
