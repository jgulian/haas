//! Handles Open Responses model requests arriving at [`MODEL_PATH`] using the configured
//! [`ModelRequestHandler`].

use std::future::Future;

use reqwest::Client;

use super::guest_request::GuestAnswer;
use crate::{ModelRequestHandler, ModelTranslator};
use domain::Fault;

pub const MODEL_PATH: &str = "/v1/";

/// Parses a model request from `body` via `T`, and gives the future that executes it via
/// `handler` and answers it.
pub(crate) fn handle_request<T: ModelTranslator>(
    client: Client,
    handler: ModelRequestHandler,
    method: &str,
    body: &[u8],
) -> Result<impl Future<Output = GuestAnswer> + Send + 'static, Fault> {
    let translated = (method == "POST")
        .then(|| T::translate_request(body))
        .transpose()?;
    let refused = |status| GuestAnswer {
        status,
        headers: Vec::new(),
        body: Vec::new(),
    };

    Ok(async move {
        let Some((mut request, request_state)) = translated else {
            return refused(405);
        };
        request.stream = Some(false);

        let Some(response) = call_model(&client, &handler, &request).await else {
            return refused(502);
        };
        let (content_type, body) = T::translate_response(request_state, response);

        GuestAnswer {
            status: 200,
            headers: vec![("content-type".to_owned(), content_type.to_owned())],
            body,
        }
    })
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
