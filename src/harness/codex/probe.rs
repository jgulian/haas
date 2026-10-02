//! The nested tools `exec` offers, learned from Codex itself: HaaS serves Codex's code-mode host
//! protocol (`--code-mode-host`) only to read the `enabled_tools` of the `Execute` request a
//! throwaway thread sends once its model call is answered with an `exec` call. No script runs
//! here. Uses `code_mode` for the tool type. Start at [`Probe::start`].

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use codex_code_mode_protocol::grpc::{
    self,
    code_mode_host_server::{CodeModeHost, CodeModeHostServer},
};
use futures_util::{Stream, StreamExt, stream};
use serde_json::{Value, json};
use tokio::{sync::oneshot, task::JoinHandle};
use tonic::{
    Request as GrpcRequest, Response as GrpcResponse, Status,
    transport::{Server, server::TcpIncoming},
};

use super::code_mode::NestedTool;

/// What the host says to anything but a probe's `Execute`: HaaS runs scripts itself.
const NO_SCRIPTS: &str = "HaaS runs exec scripts itself; this host only lists tools";

type Expected = Arc<Mutex<HashMap<String, oneshot::Sender<Vec<NestedTool>>>>>;
type Events<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// The code-mode host the app-server is pointed at.
pub(super) struct Probe {
    url: String,
    expected: Expected,
    server: JoinHandle<()>,
}

struct Host {
    expected: Expected,
    sessions: AtomicU64,
}

impl Probe {
    /// Serve on an ephemeral loopback port.
    ///
    /// # Errors
    /// Fails when the port cannot be bound.
    pub(super) async fn start() -> Result<Self, ()> {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into())
            .map_err(|error| tracing::error!("Bind the code-mode host: {error}"))?;
        let address = incoming
            .local_addr()
            .map_err(|error| tracing::error!("Read the code-mode host address: {error}"))?;
        let expected = Expected::default();
        let host = Host {
            expected: Arc::clone(&expected),
            sessions: AtomicU64::new(1),
        };
        let server = tokio::spawn(async move {
            let served = Server::builder()
                .add_service(CodeModeHostServer::new(host))
                .serve_with_incoming(incoming)
                .await;
            if let Err(error) = served {
                tracing::error!("The code-mode host stopped: {error}");
            }
        });
        Ok(Self {
            url: format!("http://{address}"),
            expected,
            server,
        })
    }

    pub(super) fn url(&self) -> &str {
        &self.url
    }

    /// The tools of the `Execute` for the `exec` call `call_id`, once Codex sends it.
    pub(super) fn expect(&self, call_id: &str) -> oneshot::Receiver<Vec<NestedTool>> {
        let (sender, receiver) = oneshot::channel();
        self.expected
            .lock()
            .expect("the probe map is never poisoned")
            .insert(call_id.to_owned(), sender);
        receiver
    }

    /// Stop waiting for `call_id`.
    pub(super) fn forget(&self, call_id: &str) {
        self.expected
            .lock()
            .expect("the probe map is never poisoned")
            .remove(call_id);
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// A model result's events with one `exec` call, `call_id`, whose script does nothing.
pub(super) fn exec_call_events(call_id: &str) -> Vec<Value> {
    let item = json!({
        "type": "custom_tool_call", "id": format!("ctc_{call_id}"), "call_id": call_id,
        "name": "exec", "input": "exit();", "status": "completed",
    });
    vec![
        json!({
            "type": "response.created",
            "response": { "id": call_id, "created_at": 0, "model": "probe" },
        }),
        json!({ "type": "response.output_item.added", "output_index": 0, "item": item }),
        json!({ "type": "response.output_item.done", "output_index": 0, "item": item }),
        json!({
            "type": "response.completed",
            "response": {
                "id": call_id, "created_at": 0, "model": "probe", "status": "completed",
                "output": [item],
                "usage": {
                    "input_tokens": 0, "input_tokens_details": { "cached_tokens": 0 },
                    "output_tokens": 0, "output_tokens_details": { "reasoning_tokens": 0 },
                    "total_tokens": 0,
                },
            },
        }),
    ]
}

#[tonic::async_trait]
impl CodeModeHost for Host {
    type OpenSessionStream = Events<grpc::SessionEvent>;
    type SubscribeToToolCallsStream = Events<grpc::ToolCall>;
    type ExecuteStream = Events<grpc::ExecuteEvent>;

    async fn open_session(
        &self,
        _request: GrpcRequest<grpc::OpenSessionRequest>,
    ) -> Result<GrpcResponse<Self::OpenSessionStream>, Status> {
        let session_id = format!("haas-{}", self.sessions.fetch_add(1, Ordering::Relaxed));
        let opened = grpc::SessionEvent {
            event: Some(grpc::session_event::Event::Opened(grpc::SessionOpened {
                session_id,
            })),
        };
        // The session lasts as long as Codex holds the stream.
        let events = stream::iter([Ok(opened)]).chain(stream::pending());
        Ok(GrpcResponse::new(Box::pin(events)))
    }

    async fn close_session(
        &self,
        _request: GrpcRequest<grpc::CloseSessionRequest>,
    ) -> Result<GrpcResponse<grpc::CloseSessionResponse>, Status> {
        Ok(GrpcResponse::new(grpc::CloseSessionResponse {}))
    }

    async fn subscribe_to_tool_calls(
        &self,
        _request: GrpcRequest<grpc::SubscribeToToolCallsRequest>,
    ) -> Result<GrpcResponse<Self::SubscribeToToolCallsStream>, Status> {
        Ok(GrpcResponse::new(Box::pin(stream::pending())))
    }

    async fn complete_tool_call(
        &self,
        _request: GrpcRequest<grpc::CompleteToolCallRequest>,
    ) -> Result<GrpcResponse<grpc::CompleteToolCallResponse>, Status> {
        Err(Status::failed_precondition(NO_SCRIPTS))
    }

    async fn acknowledge_notification(
        &self,
        _request: GrpcRequest<grpc::AcknowledgeNotificationRequest>,
    ) -> Result<GrpcResponse<grpc::AcknowledgeNotificationResponse>, Status> {
        Err(Status::failed_precondition(NO_SCRIPTS))
    }

    async fn execute(
        &self,
        request: GrpcRequest<grpc::ExecuteRequest>,
    ) -> Result<GrpcResponse<Self::ExecuteStream>, Status> {
        let request = request.into_inner();
        let sender = self
            .expected
            .lock()
            .expect("the probe map is never poisoned")
            .remove(&request.tool_call_id)
            .ok_or_else(|| Status::failed_precondition(NO_SCRIPTS))?;
        let tools = request
            .enabled_tools
            .into_iter()
            .map(NestedTool::from_definition)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| Status::invalid_argument("unknown tool kind"))?;
        let _ = sender.send(tools);
        let cell_id = "1".to_owned();
        let started = grpc::ExecuteEvent {
            event: Some(grpc::execute_event::Event::Started(
                grpc::ExecutionStarted {
                    execution_id: request.execution_id,
                    cell_id: cell_id.clone(),
                },
            )),
        };
        let outcome = grpc::ExecuteEvent {
            event: Some(grpc::execute_event::Event::Outcome(
                grpc::ExecutionOutcome {
                    cell_id,
                    content_items: Vec::new(),
                    code_mode_host_duration_ns: 0,
                    outcome: Some(grpc::execution_outcome::Outcome::Completed(
                        grpc::ExecutionCompleted { error_text: None },
                    )),
                },
            )),
        };
        Ok(GrpcResponse::new(Box::pin(stream::iter([
            Ok(started),
            Ok(outcome),
        ]))))
    }

    async fn wait(
        &self,
        _request: GrpcRequest<grpc::WaitRequest>,
    ) -> Result<GrpcResponse<grpc::WaitResponse>, Status> {
        Err(Status::failed_precondition(NO_SCRIPTS))
    }

    async fn yield_observation(
        &self,
        _request: GrpcRequest<grpc::YieldObservationRequest>,
    ) -> Result<GrpcResponse<grpc::YieldObservationResponse>, Status> {
        Err(Status::failed_precondition(NO_SCRIPTS))
    }

    async fn cancel_wait(
        &self,
        _request: GrpcRequest<grpc::CancelWaitRequest>,
    ) -> Result<GrpcResponse<grpc::CancelWaitResponse>, Status> {
        Err(Status::failed_precondition(NO_SCRIPTS))
    }

    async fn terminate(
        &self,
        _request: GrpcRequest<grpc::TerminateRequest>,
    ) -> Result<GrpcResponse<grpc::WaitResponse>, Status> {
        Err(Status::failed_precondition(NO_SCRIPTS))
    }
}
