//! Translation between a guest harness's model wire format and Open Responses.

use domain::Fault;

/// Translates between a guest harness's model wire format and Open Responses.
pub trait ModelTranslator: 'static {
    /// Per-request context kept between [`Self::translate_request`] and
    /// [`Self::translate_response`].
    type RequestState: Send;

    /// Parses the guest's HTTP request body into an Open Responses request and
    /// per-request state.
    fn translate_request(
        body: &[u8],
    ) -> Result<(open_responses::Request, Self::RequestState), Fault>;

    /// Formats the model's Open Responses answer back into `(content_type,
    /// body)` for the guest.
    fn translate_response(
        state: Self::RequestState,
        response: open_responses::Response,
    ) -> (&'static str, Vec<u8>);
}

/// Pass-through [`ModelTranslator`] for guests that speak Open Responses
/// directly.
pub struct OpenResponsesTranslator;

impl ModelTranslator for OpenResponsesTranslator {
    type RequestState = bool;

    fn translate_request(body: &[u8]) -> Result<(open_responses::Request, bool), Fault> {
        let request: open_responses::Request = serde_json::from_slice(body)
            .map_err(|_| Fault::Guest("harness: A model call we can't read"))?;
        let wants_stream = request.stream.unwrap_or(false);

        Ok((request, wants_stream))
    }

    fn translate_response(
        wants_stream: bool,
        response: open_responses::Response,
    ) -> (&'static str, Vec<u8>) {
        if wants_stream {
            let events: String = response
                .stream()
                .iter()
                .map(|event| {
                    let data = serde_json::to_value(event).expect("A stream event is JSON");
                    open_responses::server_sent_event(&data)
                })
                .collect();

            ("text/event-stream", events.into_bytes())
        } else {
            let json = serde_json::to_vec(&response).expect("An Open Responses answer is JSON");

            ("application/json", json)
        }
    }
}
