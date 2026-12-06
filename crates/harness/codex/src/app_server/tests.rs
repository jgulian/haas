use std::{collections::HashMap, sync::Arc, time::SystemTime};

use axum::{
    Json, Router,
    http::{HeaderMap, header::AUTHORIZATION},
    routing::post,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};

use super::{AppServer, AppServerConfig, CodexModelTranslator, messages::ServerMessage};
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use harness::{HarnessCapability, HarnessConfiguration, ModelRequestHandler};
use machine::Machine;

const MACHINE_ID: usize = 1;

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_codex_app_server_model_call_is_translated_and_answered() {
    let (model_call_tx, mut model_call_rx) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/v1/responses",
        post(
            move |headers: HeaderMap, Json(request): Json<open_responses::Request>| {
                let model_call_tx = model_call_tx.clone();
                async move {
                    let auth = headers
                        .get(AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    let _ = model_call_tx.send((auth, request));
                    Json(open_responses::Response {
                        id: "resp_1".into(),
                        status: "completed".into(),
                        model: "test-model".into(),
                        output: vec![open_responses::Item::Message(open_responses::Message {
                            id: Some("msg_1".into()),
                            role: open_responses::Role::Assistant,
                            content: open_responses::Content::Parts(vec![
                                open_responses::ContentPart::OutputText {
                                    text: "hello from spoofed model".into(),
                                    annotations: Vec::new(),
                                    logprobs: None,
                                },
                            ]),
                            status: Some(open_responses::Status::Completed),
                            phase: Some(open_responses::Phase::FinalAnswer),
                        })],
                        ..Default::default()
                    })
                }
            },
        ),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let model_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let harness_config = HarnessConfiguration {
        mcp_servers: HashMap::new(),
        model_request_handler: ModelRequestHandler::Remote {
            url: format!("http://{address}/v1/responses"),
            credentials: "model-secret".into(),
        },
    };
    let app_server_config = AppServerConfig {
        model: "test-model".into(),
        reasoning_effort: None,
        context_window: 100_000,
        mcp_servers: Vec::new(),
    };

    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let machine = Arc::new(
        Machine::<FirecrackerVm>::create(MACHINE_ID, specification, scratch.path())
            .await
            .unwrap(),
    );
    machine
        .add_capability::<HarnessCapability<CodexModelTranslator>>(harness_config.into())
        .await
        .unwrap();
    machine
        .add_capability::<AppServer>(app_server_config.into())
        .await
        .unwrap();
    machine.boot(SystemTime::now()).await.unwrap();

    let (cap_out_tx, _cap_out_rx) = checkpoint_queue::channel();
    let (_cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
    let (stop_tx, stop_rx) = oneshot::channel();
    let (checkpoint_tx, _checkpoint_rx) = oneshot::channel();
    let running = machine.clone();
    let run_task = tokio::spawn(async move {
        running
            .run(stop_rx, checkpoint_tx, cap_out_tx, cap_in_rx)
            .await
    });

    let app_server = machine.get_capability::<AppServer>().await.unwrap();
    let client = app_server.client();

    client.initialize().await.unwrap();
    let thread_id = client.start_thread("test-model").await.unwrap();
    client.start_turn(&thread_id, "Say hi");
    loop {
        if matches!(client.next_message().await.unwrap(), ServerMessage::TurnCompleted) {
            break;
        }
    }
    let turns = client.read_turns(&thread_id).await.unwrap();

    let (auth, model_request) = model_call_rx.recv().await.unwrap();

    let _ = stop_tx.send(());
    run_task.await.unwrap().unwrap();
    model_server.abort();
    machine.shutdown(true).await.unwrap();

    assert_eq!(auth, Some("Bearer model-secret".into()));
    assert_eq!(model_request.model.as_deref(), Some("test-model"));
    assert!(
        serde_json::to_string(&turns)
            .unwrap()
            .contains("hello from spoofed model"),
        "expected spoofed assistant reply in turns: {turns:?}"
    );
}
