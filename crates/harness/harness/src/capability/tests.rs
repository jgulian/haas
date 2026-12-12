use std::collections::HashMap;
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;
use std::time::SystemTime;

use axum::body::Bytes;
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

use super::HarnessCapability;
use crate::{
    HarnessConfiguration, McpServer, ModelCallFailure, ModelRequestHandler,
    OpenResponsesTranslator, PORT,
};
use domain::Fault;
use firecracker::{FirecrackerSpecification, FirecrackerVm, Resources};
use guest_tools::{GuestTools, GuestToolsConfig};
use machine::{Machine, SessionInstance};

const MACHINE_ID: usize = 1;

/// Runs a Firecracker [`Machine`] with `GuestTools` and `HarnessCapability`.
struct HarnessTestMachine {
    machine: Arc<Machine<FirecrackerVm>>,
    stop: oneshot::Sender<()>,
    run_task: JoinHandle<Result<(), Fault>>,
    _scratch: tempfile::TempDir,
}

impl HarnessTestMachine {
    async fn start(config: HarnessConfiguration) -> HarnessTestMachine {
        let scratch = testing::scratch();
        let resources = Resources {
            cpus: NonZeroU16::MIN,
            memory_mib: NonZeroU32::new(1024).unwrap(),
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
            .add_capability::<GuestTools>(GuestToolsConfig.into())
            .await
            .unwrap();
        machine
            .add_capability::<HarnessCapability<OpenResponsesTranslator>>(config.into())
            .await
            .unwrap();
        machine.boot(SystemTime::now()).await.unwrap();

        let (cap_out_tx, _cap_out_rx) = checkpoint_queue::channel();
        let (_cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
        let (stop, stop_rx) = oneshot::channel();
        let (checkpoint_tx, _checkpoint_rx) = oneshot::channel();
        let running = machine.clone();
        let run_task = tokio::spawn(async move {
            running
                .run(stop_rx, checkpoint_tx, cap_out_tx, cap_in_rx)
                .await
        });

        HarnessTestMachine {
            machine,
            stop,
            run_task,
            _scratch: scratch,
        }
    }

    async fn run_in_guest(&self, argv: &[&str]) -> (i32, Vec<u8>) {
        let guest_tools = self.machine.get_capability::<GuestTools>().await.unwrap();

        guest_tools.run(argv, b"").await.unwrap()
    }

    async fn shutdown(self) {
        let _ = self.stop.send(());
        self.run_task.await.unwrap().unwrap();
        self.machine.shutdown(true).await.unwrap();
    }
}

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_guest_s_mcp_request_is_forwarded_to_the_configured_server() {
    let (received_tx, mut received_rx) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/mcp",
        post(move |headers: HeaderMap, body: Bytes| {
            let received_tx = received_tx.clone();
            async move {
                let auth = headers
                    .get(AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                let _ = received_tx.send((auth, body.to_vec()));
                (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    r#"{"ok":true}"#,
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let config = HarnessConfiguration {
        mcp_servers: HashMap::from([(
            "demo".into(),
            McpServer {
                url: format!("http://{address}/mcp"),
                credentials: Some("mcp-secret".into()),
            },
        )]),
        model_request_handler: ModelRequestHandler::Remote {
            url: "http://127.0.0.1:1/unused".into(),
            credentials: String::new(),
            on_failure: ModelCallFailure::Fault,
        },
        turn_listeners: Vec::new(),
    };

    let vm = HarnessTestMachine::start(config).await;
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let response = vm
        .run_in_guest(&[
            "wget",
            "-qO-",
            "--header=Content-Type: application/json",
            &format!("--post-data={body}"),
            &format!("http://127.0.0.1:{PORT}/mcp/demo"),
        ])
        .await;
    let received = received_rx.recv().await.unwrap();
    vm.shutdown().await;
    server.abort();

    assert_eq!(response, (0, br#"{"ok":true}"#.to_vec()));
    assert_eq!(
        received,
        (Some("Bearer mcp-secret".into()), body.as_bytes().to_vec())
    );
}

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_guest_s_model_request_is_forwarded_to_the_model_handler() {
    let (received_tx, mut received_rx) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/v1/responses",
        post(
            move |headers: HeaderMap, Json(request): Json<open_responses::Request>| {
                let received_tx = received_tx.clone();
                async move {
                    let auth = headers
                        .get(AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    let _ = received_tx.send((auth, request));
                    Json(open_responses::Response {
                        id: "resp_1".into(),
                        status: "completed".into(),
                        model: "test-model".into(),
                        ..Default::default()
                    })
                }
            },
        ),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let config = HarnessConfiguration {
        mcp_servers: HashMap::new(),
        model_request_handler: ModelRequestHandler::Remote {
            url: format!("http://{address}/v1/responses"),
            credentials: "model-secret".into(),
            on_failure: ModelCallFailure::Fault,
        },
        turn_listeners: Vec::new(),
    };

    let vm = HarnessTestMachine::start(config).await;
    let body = r#"{"model":"test-model","input":"hello"}"#;
    let (exit, stdout) = vm
        .run_in_guest(&[
            "wget",
            "-qO-",
            "--header=Content-Type: application/json",
            &format!("--post-data={body}"),
            &format!("http://127.0.0.1:{PORT}/v1/responses"),
        ])
        .await;
    let (auth, request) = received_rx.recv().await.unwrap();
    vm.shutdown().await;
    server.abort();

    assert_eq!(exit, 0);
    let answer: open_responses::Response = serde_json::from_slice(&stdout).unwrap();
    assert_eq!(answer.id, "resp_1");
    assert_eq!(auth, Some("Bearer model-secret".into()));
    assert_eq!(request.model.as_deref(), Some("test-model"));
    assert_eq!(
        request.input,
        Some(open_responses::Input::Text("hello".into()))
    );
}

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_failed_model_call_faults_the_machine_with_why_it_failed_by_default() {
    let app = Router::new().route(
        "/v1/responses",
        post(|| async { (StatusCode::TOO_MANY_REQUESTS, "slow down") }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let config = HarnessConfiguration {
        mcp_servers: HashMap::new(),
        model_request_handler: ModelRequestHandler::Remote {
            url: format!("http://{address}/v1/responses"),
            credentials: String::new(),
            on_failure: ModelCallFailure::default(),
        },
        turn_listeners: Vec::new(),
    };
    let mut vm = HarnessTestMachine::start(config).await;
    let guest_tools = vm.machine.get_capability::<GuestTools>().await.unwrap();

    let body = r#"{"model":"test-model","input":"hello"}"#;
    let mut calling = tokio::spawn(async move {
        guest_tools
            .run(
                &[
                    "wget",
                    "-qO-",
                    "--header=Content-Type: application/json",
                    &format!("--post-data={body}"),
                    &format!("http://127.0.0.1:{PORT}/v1/responses"),
                ],
                b"",
            )
            .await
    });
    let fault = tokio::select! {
        ran = &mut vm.run_task => ran.unwrap().unwrap_err(),
        called = &mut calling => panic!("The guest's call was answered: {called:?}"),
    };
    calling.abort();
    vm.machine.shutdown(true).await.unwrap();
    server.abort();

    assert_eq!(
        format!("{fault:?}"),
        r#"Model("The model answered 429 Too Many Requests: slow down")"#
    );
}

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_machine_stops_and_runs_again_while_its_guest_s_model_call_waits_for_the_model() {
    let (asked_tx, mut asked_rx) = mpsc::unbounded_channel();
    let may_answer = Arc::new(Notify::new());
    let answering = may_answer.clone();
    let app = Router::new().route(
        "/v1/responses",
        post(move || {
            let asked_tx = asked_tx.clone();
            let answering = answering.clone();
            async move {
                let _ = asked_tx.send(());
                answering.notified().await;
                Json(open_responses::Response {
                    id: "resp_1".into(),
                    status: "completed".into(),
                    model: "test-model".into(),
                    ..Default::default()
                })
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let config = HarnessConfiguration {
        mcp_servers: HashMap::new(),
        model_request_handler: ModelRequestHandler::Remote {
            url: format!("http://{address}/v1/responses"),
            credentials: String::new(),
            on_failure: ModelCallFailure::Fault,
        },
        turn_listeners: Vec::new(),
    };
    let vm = HarnessTestMachine::start(config).await;
    let guest_tools = vm.machine.get_capability::<GuestTools>().await.unwrap();

    // Thing: the guest calls the model, which holds its answer.
    let body = r#"{"model":"test-model","input":"hello"}"#;
    let calling = tokio::spawn(async move {
        guest_tools
            .run(
                &[
                    "wget",
                    "-qO-",
                    "--header=Content-Type: application/json",
                    &format!("--post-data={body}"),
                    &format!("http://127.0.0.1:{PORT}/v1/responses"),
                ],
                b"",
            )
            .await
            .unwrap()
    });
    asked_rx.recv().await.unwrap();

    // Stop the machine while the call waits, and run it again
    let _ = vm.stop.send(());
    vm.run_task.await.unwrap().unwrap();
    let (cap_out_tx, _cap_out_rx) = checkpoint_queue::channel();
    let (_cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
    let (stop, stop_rx) = oneshot::channel();
    let (checkpoint_tx, _checkpoint_rx) = oneshot::channel();
    let running = vm.machine.clone();
    let run_task = tokio::spawn(async move {
        running
            .run(stop_rx, checkpoint_tx, cap_out_tx, cap_in_rx)
            .await
    });

    // The model answers the call
    may_answer.notify_one();
    let (exit, stdout) = calling.await.unwrap();
    let _ = stop.send(());
    run_task.await.unwrap().unwrap();
    vm.machine.shutdown(true).await.unwrap();
    server.abort();

    assert_eq!(exit, 0);
    let answer: open_responses::Response = serde_json::from_slice(&stdout).unwrap();
    assert_eq!(answer.id, "resp_1");
    assert!(asked_rx.try_recv().is_err(), "The model is asked once");
}
