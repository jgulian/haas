use std::sync::{Arc, Mutex};

use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
use serde_json::{Value, json};

pub(crate) enum Step {
    Tool { name: &'static str, args: Value },
    Text(&'static str),
}

/// An OpenAI-compatible model that answers the build agent's requests with scripted steps.
pub(crate) struct Model {
    steps: Vec<Step>,
    pub(crate) requests: Mutex<Vec<(String, Value)>>,
}

impl Model {
    pub(crate) fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps,
            requests: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/v1/chat/completions", post(completion))
            .with_state(self.clone())
    }
}

/// OpenCode configuration that routes both configured models to the mock served at `url`.
pub(crate) fn opencode_config(url: &str) -> Value {
    json!({
        "autoupdate": false, "share": "disabled", "model": "mock/mock", "small_model": "mock/mock",
        "provider": {"mock": {
            "npm": "@ai-sdk/openai-compatible", "name": "mock",
            "options": {"baseURL": format!("{url}/v1"), "apiKey": "mock"},
            "models": {"mock": {"name": "mock", "limit": {"context": 32000, "output": 1000}}}
        }}
    })
}

async fn completion(
    State(model): State<Arc<Model>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    let (delta, finish) = if headers
        .get("x-haas-agent")
        .is_some_and(|agent| agent == "build")
    {
        let mut requests = model.requests.lock().unwrap();
        let index = requests.len();
        let session = headers
            .get("x-haas-session-id")
            .and_then(|id| id.to_str().ok())
            .unwrap_or_default();
        requests.push((session.into(), body));

        match model.steps.get(index) {
            Some(Step::Tool { name, args }) => (
                json!({"tool_calls": [{"index": 0, "id": format!("call_{index}"), "type": "function", "function": {"name": name, "arguments": args.to_string()}}]}),
                "tool_calls",
            ),
            Some(Step::Text(text)) => (json!({"content": text}), "stop"),
            None => (json!({"content": "Unexpected extra model request"}), "stop"),
        }
    } else {
        // Title generation is independent of the main turn.
        (json!({"content": "Workspace tool test"}), "stop")
    };

    let chunks = [
        json!({"id":"mock", "object":"chat.completion.chunk", "model":"mock", "choices":[{"index":0,"delta":delta,"finish_reason":null}]}),
        json!({"id":"mock", "object":"chat.completion.chunk", "model":"mock", "choices":[{"index":0,"delta":{},"finish_reason":finish}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}),
    ];
    let stream = chunks
        .iter()
        .map(|chunk| format!("data: {chunk}\n\n"))
        .collect::<String>()
        + "data: [DONE]\n\n";

    ([("content-type", "text/event-stream")], stream)
}
