use std::collections::HashMap;
use std::future::pending;
use std::net::Ipv4Addr;
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;

use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

use super::messages::ThreadReadResponse;
use super::{AppServer, AppServerConfig, CodexModelTranslator};
use firecracker::{FirecrackerSpecification, FirecrackerVm, Resources};
use harness::{
    HarnessCapability, HarnessConfiguration, ModelCallFailure, ModelRequestHandler, UserMessage,
};
use machine::{Capability, CapabilityAddress, CapabilityMessage, Machine, SessionInstance};

const MACHINE_ID: usize = 1;

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_steer_starts_a_turn_whose_model_call_is_translated() {
    let (model_call_tx, mut model_call_rx) = mpsc::unbounded_channel();
    // The model never answers, so the turn doesn't end: an ended turn's history
    // goes to the harness's database.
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
                    pending::<Json<open_responses::Response>>().await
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
            on_failure: ModelCallFailure::Fault,
        },
        turn_listeners: Vec::new(),
    };
    let app_server_config = AppServerConfig {
        model: "test-model".into(),
        reasoning_effort: None,
        context_window: 100_000,
        mcp_servers: Vec::new(),
        exec_server: Ipv4Addr::LOCALHOST,
    };

    let scratch = testing::scratch();
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(1024).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker(), resources);
    let machine = Arc::new(
        Machine::<FirecrackerVm>::create(
            SessionInstance {
                session: 1,
                id: MACHINE_ID,
            },
            specification,
            scratch.path(),
        )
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
    machine.boot().await.unwrap();

    let (cap_out_tx, _cap_out_rx) = checkpoint_queue::channel();
    let (mut cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
    let (_stop_tx, stop_rx) = oneshot::channel();
    let (checkpoint_tx, _checkpoint_rx) = oneshot::channel();
    let running = machine.clone();
    let mut run_task = tokio::spawn(async move {
        running
            .run(stop_rx, checkpoint_tx, cap_out_tx, cap_in_rx)
            .await
    });

    let steer = UserMessage::Steer {
        text: "Say hi".into(),
    };
    cap_in_tx.send(CapabilityMessage {
        from: CapabilityAddress {
            machine: MACHINE_ID,
            name: HarnessCapability::<CodexModelTranslator>::name().to_owned(),
        },
        to: CapabilityAddress {
            machine: MACHINE_ID,
            name: AppServer::name().to_owned(),
        },
        value: rmpv::ext::to_value(steer).unwrap(),
    });
    let (auth, model_request) = tokio::select! {
        model_call = model_call_rx.recv() => model_call.unwrap(),
        ran = &mut run_task => panic!("The machine stopped before the model was called: {ran:?}"),
    };

    // Aborted, not stopped: the machine takes a stop only between hooks, and the
    // harness's hook is waiting for the model's answer.
    run_task.abort();
    model_server.abort();
    machine.shutdown(true).await.unwrap();

    assert_eq!(auth, Some("Bearer model-secret".into()));
    assert_eq!(model_request.model.as_deref(), Some("test-model"));
    let Some(open_responses::Input::Items(input)) = model_request.input else {
        panic!("Codex calls the model with items");
    };
    let Some(open_responses::Item::Message(steered)) = input.last() else {
        panic!("Codex's last input item is the steer's message: {input:?}");
    };
    assert_eq!(steered.role, open_responses::Role::User);
    assert_eq!(
        steered.content,
        open_responses::Content::Parts(vec![open_responses::ContentPart::InputText {
            text: "Say hi".into()
        }])
    );
}

#[test]
fn a_thread_s_turns_become_its_history_in_order() {
    let answer = json!({"thread": {"id": "thread_1", "turns": [
        {"id": "turn_1", "status": "completed", "items": [
            {"type": "userMessage", "id": "user_1", "content": [
                {"type": "text", "text": "run echo", "text_elements": []},
                {"type": "image", "url": "https://example.com/cat.png"},
            ]},
            {"type": "reasoning", "id": "rs_1", "summary": ["About echo"], "content": []},
            {"type": "commandExecution", "id": "call_1", "command": "/bin/bash -lc 'echo hi'",
                "status": "completed", "aggregatedOutput": "hi\n", "exitCode": 0},
            {"type": "contextCompaction", "id": "compaction_1"},
        ]},
        {"id": "turn_2", "status": "interrupted", "items": []},
        {"id": "turn_3", "status": "completed", "items": [
            {"type": "mcpToolCall", "id": "call_2", "server": "demo", "tool": "echo",
                "status": "completed", "arguments": {"text": "hi"},
                "result": {"content": [{"type": "text", "text": "echoed hi"}]}, "error": null},
            {"type": "agentMessage", "id": "msg_1", "text": "Done", "phase": "final_answer"},
        ]},
    ]}});

    let response: ThreadReadResponse = serde_json::from_value(answer).unwrap();

    assert_eq!(
        response.into_history(),
        vec![
            open_responses::Item::Message(open_responses::Message {
                id: Some("user_1".into()),
                role: open_responses::Role::User,
                content: open_responses::Content::Parts(vec![
                    open_responses::ContentPart::InputText {
                        text: "run echo".into()
                    }
                ]),
                status: None,
                phase: None,
            }),
            open_responses::Item::Reasoning(open_responses::Reasoning {
                id: Some("rs_1".into()),
                summary: vec![open_responses::ContentPart::SummaryText {
                    text: "About echo".into()
                }],
                content: None,
                encrypted_content: None,
            }),
            open_responses::Item::FunctionCall(open_responses::FunctionCall {
                id: None,
                call_id: "call_1".into(),
                name: "exec_command".into(),
                arguments: r#"{"cmd":"/bin/bash -lc 'echo hi'"}"#.into(),
                status: None,
            }),
            open_responses::Item::FunctionCallOutput(open_responses::FunctionCallOutput {
                id: None,
                call_id: "call_1".into(),
                output: open_responses::Content::Text("hi\n".into()),
                status: None,
            }),
            open_responses::Item::FunctionCall(open_responses::FunctionCall {
                id: None,
                call_id: "call_2".into(),
                name: "mcp__demo__echo".into(),
                arguments: r#"{"text":"hi"}"#.into(),
                status: None,
            }),
            open_responses::Item::FunctionCallOutput(open_responses::FunctionCallOutput {
                id: None,
                call_id: "call_2".into(),
                output: open_responses::Content::Parts(vec![
                    open_responses::ContentPart::InputText {
                        text: "echoed hi".into()
                    }
                ]),
                status: None,
            }),
            open_responses::Item::Message(open_responses::Message {
                id: Some("msg_1".into()),
                role: open_responses::Role::Assistant,
                content: open_responses::Content::Parts(vec![
                    open_responses::ContentPart::OutputText {
                        text: "Done".into(),
                        annotations: Vec::new(),
                        logprobs: None,
                    }
                ]),
                status: Some(open_responses::Status::Completed),
                phase: Some(open_responses::Phase::FinalAnswer),
            }),
        ]
    );
}
