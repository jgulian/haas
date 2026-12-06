//! Handles Open Responses model requests arriving at [`MODEL_PATH`] using the configured
//! [`ModelRequestHandler`].

use reqwest::Client;

use crate::{ModelRequestHandler, ModelTranslator};
use domain::Fault;

pub const MODEL_PATH: &str = "/v1/";

/// Parses a model request from `body` via `T`, executes it via `handler`, and returns
/// `(status, headers, body)`.
pub(crate) async fn handle_request<T: ModelTranslator>(
    client: &Client,
    handler: &ModelRequestHandler,
    method: &str,
    body: &[u8],
) -> Result<(u16, Vec<(String, String)>, Vec<u8>), Fault> {
    if method != "POST" {
        return Ok((405, Vec::new(), Vec::new()));
    }

    let (mut request, request_state) = T::translate_request(body)?;
    request.stream = Some(false);

    let response = match call_model(client, handler, &request).await {
        Some(response) => response,
        None => return Ok((502, Vec::new(), Vec::new())),
    };

    let (content_type, response_body) = T::translate_response(request_state, response);

    Ok((
        200,
        vec![("content-type".to_owned(), content_type.to_owned())],
        response_body,
    ))
}

async fn call_model(
    client: &Client,
    handler: &ModelRequestHandler,
    request: &open_responses::Request,
) -> Option<open_responses::Response> {
    match handler {
        ModelRequestHandler::Remote { url, credentials } => {
            let answered = client
                .post(url)
                .bearer_auth(credentials)
                .json(request)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .ok()?;

            answered.json().await.ok()
        }
    }
}
