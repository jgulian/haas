//! Handles Open Responses model requests arriving at [`MODEL_PATH`] using the
//! configured [`ModelRequestHandler`].

use std::future::Future;

use reqwest::Client;

use super::guest_request::GuestAnswer;
use crate::{ModelCallFailure, ModelRequestHandler, ModelTranslator};
use domain::Fault;

pub const MODEL_PATH: &str = "/v1/";

/// Parses a model request from `body` via `T`, and gives the future that
/// executes it via `handler` and answers it. When the model call fails
/// ([`call_model`]), it answers as `handler`'s [`ModelCallFailure`] says: with
/// 502, or with why it failed, which faults the session.
pub(crate) fn handle_request<T: ModelTranslator>(
    client: Client,
    handler: ModelRequestHandler,
    method: &str,
    body: &[u8],
) -> Result<impl Future<Output = Result<GuestAnswer, String>> + Send + 'static, Fault> {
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
            return Ok(refused(405));
        };
        request.stream = Some(false);

        let ModelRequestHandler::Remote { on_failure, .. } = &handler;
        let response = match call_model(&client, &handler, &request).await {
            Ok(response) => response,
            Err(why) => match on_failure {
                ModelCallFailure::Fault => return Err(why),
                ModelCallFailure::BadGateway => return Ok(refused(502)),
            },
        };
        let (content_type, body) = T::translate_response(request_state, response);

        Ok(GuestAnswer {
            status: 200,
            headers: vec![("content-type".to_owned(), content_type.to_owned())],
            body,
        })
    })
}

/// Sends `request` to the model `handler` names and gives its answer, or why
/// there's none: the call couldn't be sent, its answer couldn't be read, the
/// model answered with an error status, given with the model's answer, or its
/// answer isn't an Open Responses answer. It logs why as a warning, with the
/// model's URL, and gives it without the URL or the request's headers.
async fn call_model(
    client: &Client,
    handler: &ModelRequestHandler,
    request: &open_responses::Request,
) -> Result<open_responses::Response, String> {
    let ModelRequestHandler::Remote {
        url, credentials, ..
    } = handler;
    let called = async {
        let answered = client
            .post(url)
            .bearer_auth(credentials)
            .json(request)
            .send()
            .await
            .map_err(|error| format!("Sending the call failed: {:?}", error.without_url()))?;
        let status = answered.status();
        let body = answered.bytes().await.map_err(|error| {
            format!(
                "Reading the model's answer failed: {:?}",
                error.without_url()
            )
        })?;
        if !status.is_success() {
            let body = String::from_utf8_lossy(&body);
            return Err(format!("The model answered {status}: {body}"));
        }

        serde_json::from_slice(&body)
            .map_err(|error| format!("The model answered what we can't read: {error}"))
    };

    called
        .await
        .inspect_err(|why| tracing::warn!("A model call to {url} failed: {why}"))
}
