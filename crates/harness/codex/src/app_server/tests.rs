use std::net::{Ipv4Addr, SocketAddr};
use std::num::{NonZeroU16, NonZeroU32};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue};
use axum::routing::post;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::net::TcpListener;
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::sync::{oneshot, watch};

use super::messages::ThreadReadResponse;
use super::{AppServer, AppServerConfig};
use file_store::local::LocalFileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm, Resources};
use harness::UserMessage;
use machine::{CapabilityEvent, CheckpointRequest, Machine, SessionInstance, VmStateChange};
use network_relay::{NetworkRelay, NetworkRelayConfig, Route, RouteCheckpoint};

const MACHINE_ID: usize = 1;

/// The model's answer to every call, as the events Codex reads.
const MODEL_ANSWER: &str = r#"event: response.output_item.done
data: {"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"Hello!","annotations":[]}]}}

event: response.completed
data: {"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[]}}

"#;

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_checkpoint_writes_the_history_of_a_turn_whose_model_call_goes_through_the_gateway() {
    // Setup
    let (model, mut model_calls, answer) = start_model().await;
    answer.send(true).unwrap();
    let database = harness::connect();
    let _routes = harness::router(database.clone()).await;
    let instance = new_instance();
    send_message(&database, instance.session, "Say hello").await;
    let scratch = testing::scratch();
    let machine = Machine::<FirecrackerVm>::create(instance, specification(), scratch.path())
        .await
        .unwrap();
    add_capabilities(&machine, model).await;

    // Execution
    let requested_first = run_until_checkpoint(&machine).await;
    machine.boot().await.unwrap();
    machine
        .on_event(CapabilityEvent::CheckpointComplete(1))
        .await
        .unwrap();
    let requested_second = run_until_checkpoint(&machine).await;
    machine
        .on_event(CapabilityEvent::CheckpointPreStateChange)
        .await
        .unwrap();
    machine.shutdown(true).await.unwrap();

    // Checks
    assert_eq!(
        (requested_first, requested_second),
        (VmStateChange::Boot, VmStateChange::Shutdown)
    );
    assert_eq!(
        model_calls.recv().await.unwrap().unwrap(),
        "Bearer model-secret"
    );
    assert_eq!(
        last_messages(&database, instance.session).await,
        [
            ("user".to_owned(), "Say hello".to_owned(), false),
            ("assistant".to_owned(), "Hello!".to_owned(), false),
        ]
    );
}

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn an_agent_restored_during_a_turn_finishes_it() {
    // Setup
    let (model, mut model_calls, answer) = start_model().await;
    let database = harness::connect();
    let _routes = harness::router(database.clone()).await;
    let instance = new_instance();
    send_message(&database, instance.session, "Say hello").await;
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let machine = Machine::<FirecrackerVm>::create(instance, specification(), scratch.path())
        .await
        .unwrap();
    add_capabilities(&machine, model).await;

    // Execution: the checkpoint is taken while the model is being called.
    run_until_checkpoint(&machine).await;
    machine.boot().await.unwrap();
    machine
        .on_event(CapabilityEvent::CheckpointComplete(1))
        .await
        .unwrap();
    run_until(&machine, async |_| model_calls.recv().await).await;
    machine
        .on_event(CapabilityEvent::CheckpointPreStateChange)
        .await
        .unwrap();
    let save = machine
        .checkpoint_and_pause("machine", &file_store)
        .await
        .unwrap();
    machine.shutdown(true).await.unwrap();
    drop(machine);

    let restored_scratch = testing::scratch();
    let restored = Machine::<FirecrackerVm>::restore(
        instance,
        specification(),
        &save,
        "machine",
        &file_store,
        restored_scratch.path(),
    )
    .await
    .unwrap();
    add_capabilities(&restored, model).await;
    restored
        .on_event(CapabilityEvent::CheckpointComplete(2))
        .await
        .unwrap();
    restored.resume().await.unwrap();
    answer.send(true).unwrap();
    let requested = run_until_checkpoint(&restored).await;
    restored
        .on_event(CapabilityEvent::CheckpointPreStateChange)
        .await
        .unwrap();
    restored.shutdown(true).await.unwrap();

    // Checks
    assert_eq!(requested, VmStateChange::Shutdown);
    assert_eq!(
        last_messages(&database, instance.session).await,
        [
            ("user".to_owned(), "Say hello".to_owned(), true),
            ("assistant".to_owned(), "Hello!".to_owned(), false),
        ]
    );
}

/// Starts a model server, and gives its address, the `Authorization` header of
/// each call as it gets it, and what has it answer the calls once it's true.
async fn start_model() -> (
    SocketAddr,
    UnboundedReceiver<Option<HeaderValue>>,
    watch::Sender<bool>,
) {
    let (call, calls) = mpsc::unbounded_channel();
    let (answer, answering) = watch::channel(false);
    let app = Router::new().route(
        "/v1/responses",
        post(move |headers: HeaderMap| {
            let _ = call.send(headers.get(AUTHORIZATION).cloned());
            let mut answering = answering.clone();
            async move {
                let _ = answering.wait_for(|answer| *answer).await;

                ([(CONTENT_TYPE, "text/event-stream")], MODEL_ANSWER)
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    (address, calls, answer)
}

/// An instance of a session no other run of the tests had, since they share a
/// database.
fn new_instance() -> SessionInstance {
    let session = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;

    SessionInstance {
        session,
        id: MACHINE_ID,
    }
}

fn specification() -> FirecrackerSpecification {
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(1024).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };

    FirecrackerSpecification::new(testing::alpine(), resources)
}

/// Adds an app server whose agent calls the model server at `model`.
async fn add_capabilities(machine: &Machine<FirecrackerVm>, model: SocketAddr) {
    let network_relay_config = NetworkRelayConfig {
        routes: vec![Route {
            path_prefix: AppServerConfig::MODEL_PATH.into(),
            url: format!("http://{model}/v1/responses"),
            credentials: Some("model-secret".into()),
            checkpoint: RouteCheckpoint::Never,
        }],
        ..NetworkRelayConfig::default()
    };
    let app_server_config = AppServerConfig {
        model: "test-model".into(),
        reasoning_effort: None,
        context_window: 100_000,
        mcp_servers: Vec::new(),
        gateway: network_relay_config.haas_control(),
        workspace: 2,
        exec_server: Ipv4Addr::LOCALHOST,
    };

    machine
        .add_capability::<NetworkRelay>(network_relay_config.into())
        .await
        .unwrap();
    machine
        .add_capability::<AppServer>(app_server_config.into())
        .await
        .unwrap();
}

/// The last two entries of `session`'s history, oldest first: each one's role
/// and text, and whether it's committed.
async fn last_messages(database: &PgPool, session: i64) -> Vec<(String, String, bool)> {
    sqlx::query_as(
        "SELECT entry -> 'item' ->> 'role', entry -> 'item' -> 'content' -> 0 ->> 'text',
                (entry -> 'committed')::BOOLEAN
         FROM history_entries
         WHERE id = (SELECT entry FROM history_ends WHERE session = $1)
            OR id = (SELECT parent FROM history_entries
                     JOIN history_ends ON history_ends.entry = history_entries.id
                     WHERE session = $1)
         ORDER BY id",
    )
    .bind(session)
    .fetch_all(database)
    .await
    .unwrap()
}

/// Records a steer with `text` for `session`'s agent, as the API does.
async fn send_message(database: &PgPool, session: i64, text: &str) {
    let steer: Value = serde_json::to_value(UserMessage::Steer { text: text.into() }).unwrap();
    sqlx::query("INSERT INTO send_message_requests (session, request_data) VALUES ($1, $2)")
        .bind(session)
        .bind(steer)
        .execute(database)
        .await
        .unwrap();
}

/// Runs `machine` until a capability requests a checkpoint, and gives the
/// change to the VM it's to make.
async fn run_until_checkpoint(machine: &Machine<FirecrackerVm>) -> VmStateChange {
    run_until(machine, async |checkpoint_request| {
        checkpoint_request
            .await
            .expect("The machine runs until a checkpoint is requested")
            .state_change
    })
    .await
}

/// Runs `machine` until `event` is done, which is given what receives the first
/// checkpoint request, and gives what it gave.
async fn run_until<T>(
    machine: &Machine<FirecrackerVm>,
    event: impl AsyncFnOnce(oneshot::Receiver<CheckpointRequest>) -> T,
) -> T {
    let (messages_out, _messages_out_receiver) = checkpoint_queue::channel();
    let (_messages_in_sender, messages_in) = checkpoint_queue::channel();
    let (stop, stopped) = oneshot::channel();
    let (checkpoint_requests, checkpoint_request) = oneshot::channel();

    let (ran, given) = tokio::join!(
        machine.run(stopped, checkpoint_requests, messages_out, messages_in),
        async {
            let given = event(checkpoint_request).await;
            stop.send(()).unwrap();

            given
        },
    );
    ran.unwrap();

    given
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
