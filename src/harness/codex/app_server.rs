//! The app-server protocol, as the harness manager speaks it to `codex app-server` over its stdio:
//! JSON-RPC without the `jsonrpc` field, one message per line. A request's answer comes back on
//! its own, so the caller can go on taking Codex's messages, which Codex may need answered
//! before it answers. Start at [`AppServer::connect`].

use std::{
    collections::HashMap,
    future::Future,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

use super::CodexToolCall;
use crate::{
    harness::contract::{ToolDefinition, ToolResult},
    tools::ToolCall,
};

/// The name [`ModelProvider::Haas`] has in Codex's configuration.
const HAAS_PROVIDER: &str = "haas";

/// The ID of the environment threads' commands and file operations run in.
const WORKSPACE_ENVIRONMENT: &str = "workspace";

/// A connection to a running `codex app-server`'s stdio. Owns the connection, whose closing
/// ends the process, and the tasks that read and write it.
pub(super) struct AppServer {
    requests: CodexRequests,
    messages: mpsc::UnboundedReceiver<Result<CodexMessage>>,
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
}

/// What HaaS sends Codex: requests, whose answers arrive while the connection reads on, and
/// answers to Codex's own. Cloning shares the connection.
#[derive(Clone)]
pub(super) struct CodexRequests {
    stdin: mpsc::UnboundedSender<Vec<u8>>,
    /// The requests sent that wait for their answer, by ID.
    waiting: Waiting,
    next_id: Arc<AtomicU64>,
}

type Waiting = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value>>>>>;

/// What Codex sends that isn't the answer to one of our requests.
#[derive(Debug)]
pub(super) enum CodexMessage {
    Notification(Notification),
    /// A call to one of the thread's own tools, which Codex waits on until
    /// [`CodexRequests::answer_tool_call`] answers it.
    ToolCall(DynamicToolCall),
}

/// A notification from Codex, such as `turn/started`.
#[derive(Debug, Deserialize)]
pub(super) struct Notification {
    pub(super) method: String,
    #[serde(default)]
    pub(super) params: Value,
}

/// A line from Codex, before it is told apart: a response has an `id`, a notification a `method`.
#[derive(Deserialize)]
struct RawMessage {
    id: Option<Value>,
    method: Option<String>,
    #[serde(default)]
    params: Value,
    result: Option<Value>,
    error: Option<Value>,
}

/// A call to one of a thread's own tools, from `item/tool/call`.
#[derive(Debug)]
pub(super) struct DynamicToolCall {
    /// Codex's ID for its request, which the answer names.
    request_id: Value,
    pub(super) tool_call: CodexToolCall,
    pub(super) call: ToolCall,
}

/// `item/tool/call`'s parameters, as far as they are followed.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolCallParams {
    thread_id: String,
    call_id: String,
    tool: String,
    arguments: Value,
}

/// Where a thread's model calls go.
#[derive(Clone, Debug)]
pub(super) enum ModelProvider {
    /// HaaS's own provider: the Responses API at `url`, which signs nothing, so Codex sends no
    /// credentials. Its calls offer no web search, which only OpenAI's endpoint runs.
    Haas { url: String },
    /// Codex's built-in OpenAI provider, signed with the login in Codex's `auth.json`.
    OpenAi,
}

impl AppServer {
    /// Opens the connection to the `codex app-server` whose stdio is `stdio`.
    ///
    /// # Errors
    /// Codex doesn't answer `initialize`.
    pub(super) async fn connect(stdio: UnixStream) -> Result<Self> {
        let (stdout, mut input) = stdio.into_split();
        let (stdin, mut unsent) = mpsc::unbounded_channel::<Vec<u8>>();
        let writer = tokio::spawn(async move {
            while let Some(line) = unsent.recv().await {
                if input.write_all(&line).await.is_err() {
                    return;
                }
            }
        });
        let waiting = Waiting::default();
        let (sender, messages) = mpsc::unbounded_channel();
        let answers = waiting.clone();
        let reader = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            let ended = loop {
                let line = match lines.next_line().await {
                    Ok(Some(line)) => line,
                    Ok(None) => break anyhow::anyhow!("Codex exited"),
                    Err(error) => break anyhow::Error::from(error).context("read from Codex"),
                };
                match read(&line, &answers) {
                    Ok(None) => {}
                    // Fails only once the connection is dropped, and then nobody reads on.
                    Ok(Some(message)) => {
                        let _ = sender.send(Ok(message));
                    }
                    Err(error) => break error,
                }
            };
            // The requests still waiting never get their answer.
            answers.lock().expect("no reader panics").clear();
            let _ = sender.send(Err(ended));
        });
        let server = Self {
            requests: CodexRequests {
                stdin,
                waiting,
                next_id: Arc::default(),
            },
            messages,
            reader,
            writer,
        };

        // A thread's `environments` are experimental.
        let params = json!({
            "clientInfo": {"name": "haas", "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"experimentalApi": true},
        });
        server.requests.request("initialize", params).await?;
        server.requests.send(&json!({"method": "initialized"}))?;
        Ok(server)
    }

    /// What sends to Codex.
    pub(super) fn requests(&self) -> &CodexRequests {
        &self.requests
    }

    /// The next message from Codex. Cancel safe.
    ///
    /// # Errors
    /// Codex exited, or sent something this connection doesn't expect.
    pub(super) async fn next_message(&mut self) -> Result<CodexMessage> {
        match self.messages.recv().await {
            Some(message) => message,
            None => bail!("the connection to Codex stopped"),
        }
    }
}

impl CodexRequests {
    /// Starts a thread on `model`, working in the workspace's `workdir`, and returns its ID. Its
    /// model calls go to `provider`, with `instructions` beside Codex's own and at
    /// `reasoning_effort` when one is given, its commands and file operations to the workspace,
    /// and calls to its own `tools` come back as [`CodexMessage::ToolCall`]. It asks for no
    /// approvals, since nothing would give them, runs commands without Codex's sandbox, since the
    /// workspace's VM is the boundary, and has no `request_user_input` tool.
    ///
    /// # Errors
    /// Codex refuses the thread, or its answer has no thread ID.
    pub(super) fn start_thread(
        &self,
        model: &str,
        workdir: &str,
        tools: &[ToolDefinition],
        instructions: Option<&str>,
        reasoning_effort: Option<&str>,
        provider: &ModelProvider,
    ) -> impl Future<Output = Result<String>> + Send + 'static {
        let tools: Vec<Value> = tools
            .iter()
            .map(|tool| {
                json!({
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "inputSchema": tool.parameters,
                })
            })
            .collect();
        let mut config = provider.config();
        if let Some(effort) = reasoning_effort {
            config["model_reasoning_effort"] = Value::from(effort);
        }
        let params = json!({
            "model": model,
            "modelProvider": provider.name(),
            "cwd": workdir,
            "environments": [{"environmentId": WORKSPACE_ENVIRONMENT, "cwd": workdir}],
            "approvalPolicy": "never",
            "sandbox": "danger-full-access",
            "developerInstructions": instructions,
            "config": config,
            "dynamicTools": tools,
        });
        let started = self.request("thread/start", params);
        async move {
            let started = started.await?;
            let Some(thread) = started["thread"]["id"].as_str() else {
                bail!("Codex started a thread without an ID: {started}");
            };
            Ok(thread.to_owned())
        }
    }

    /// Resumes `thread` from its rollout file at `path`, on `model`, which Codex would otherwise
    /// swap for its default. Everything else [`Self::start_thread`] set is in the file, except
    /// where its model calls go, which is `provider` again.
    ///
    /// # Errors
    /// Codex refuses to resume it.
    pub(super) fn resume_thread(
        &self,
        thread: &str,
        path: &Path,
        model: &str,
        provider: &ModelProvider,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        let params = json!({
            "threadId": thread,
            "path": path,
            "model": model,
            "modelProvider": provider.name(),
            "config": provider.config(),
        });
        let resumed = self.request("thread/resume", params);
        async move {
            resumed.await?;
            Ok(())
        }
    }

    /// Starts a turn on the idle `thread` with the user's `text`, and returns the turn's ID.
    /// Without `text`, the model picks up from the thread's history as it stands.
    ///
    /// # Errors
    /// Codex refuses the turn, or its answer has no turn ID.
    pub(super) fn start_turn(
        &self,
        thread: &str,
        text: Option<&str>,
    ) -> impl Future<Output = Result<String>> + Send + 'static {
        let input = match text {
            Some(text) => json!([{"type": "text", "text": text}]),
            None => json!([]),
        };
        let params = json!({"threadId": thread, "input": input});
        let started = self.request("turn/start", params);
        async move {
            let started = started.await?;
            let Some(turn) = started["turn"]["id"].as_str() else {
                bail!("Codex started a turn without an ID: {started}");
            };
            Ok(turn.to_owned())
        }
    }

    /// Adds the user's `text` to `thread`'s running turn `turn`.
    ///
    /// # Errors
    /// Codex refuses it, as when the turn already ended.
    pub(super) fn steer_turn(
        &self,
        thread: &str,
        turn: &str,
        text: &str,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        let params = json!({
            "threadId": thread,
            "expectedTurnId": turn,
            "input": [{"type": "text", "text": text}],
        });
        let steered = self.request("turn/steer", params);
        async move {
            steered.await?;
            Ok(())
        }
    }

    /// Interrupts `thread`'s running turn `turn`.
    ///
    /// # Errors
    /// Codex refuses it, as when the turn already ended.
    pub(super) fn interrupt_turn(
        &self,
        thread: &str,
        turn: &str,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        let params = json!({"threadId": thread, "turnId": turn});
        let interrupted = self.request("turn/interrupt", params);
        async move {
            interrupted.await?;
            Ok(())
        }
    }

    /// Gives the model `result` as `call`'s output, without waiting.
    ///
    /// # Errors
    /// Codex can't be written to.
    pub(super) fn answer_tool_call(&self, call: DynamicToolCall, result: ToolResult) -> Result<()> {
        let (text, success) = match result {
            ToolResult::Output(text) => (text, true),
            ToolResult::Error(text) => (text, false),
        };
        let answer = json!({
            "contentItems": [{"type": "inputText", "text": text}],
            "success": success,
        });
        self.send(&json!({"id": call.request_id, "result": answer}))
    }

    /// Sends a request at once, and returns its answer once it arrives.
    fn request(
        &self,
        method: &str,
        params: Value,
    ) -> impl Future<Output = Result<Value>> + Send + 'static {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply, answer) = oneshot::channel();
        self.waiting
            .lock()
            .expect("no reader panics")
            .insert(id, reply);
        let sent = self.send(&json!({"id": id, "method": method, "params": params}));
        let method = method.to_owned();
        async move {
            sent?;
            let Ok(answer) = answer.await else {
                bail!("Codex exited before it answered {method}");
            };
            answer.context(method)
        }
    }

    /// Queues `message` for Codex.
    fn send(&self, message: &Value) -> Result<()> {
        let mut line = serde_json::to_vec(message)?;
        line.push(b'\n');
        self.stdin.send(line).ok().context("Codex's input closed")
    }
}

/// Reads one line from Codex: an answer goes to the request in `waiting` it answers, and
/// anything else is returned.
///
/// # Errors
/// The line isn't a message this connection expects.
fn read(line: &str, waiting: &Waiting) -> Result<Option<CodexMessage>> {
    let raw: RawMessage =
        serde_json::from_str(line).with_context(|| format!("parse Codex's message {line:?}"))?;
    match (raw.id, raw.method) {
        (Some(id), None) => {
            let result = match raw.error {
                Some(error) => Err(anyhow::anyhow!("Codex refused it: {error}")),
                None => Ok(raw.result.unwrap_or(Value::Null)),
            };
            let reply = id
                .as_u64()
                .and_then(|id| waiting.lock().expect("no reader panics").remove(&id));
            let Some(reply) = reply else {
                bail!("Codex answered request {id}, which is not open");
            };
            // Fails only once the asker stopped waiting.
            let _ = reply.send(result);
            Ok(None)
        }
        (None, Some(method)) => Ok(Some(CodexMessage::Notification(Notification {
            method,
            params: raw.params,
        }))),
        (Some(request_id), Some(method)) if method == "item/tool/call" => {
            let params: ToolCallParams =
                serde_json::from_value(raw.params).context("parse Codex's item/tool/call")?;
            Ok(Some(CodexMessage::ToolCall(DynamicToolCall {
                request_id,
                tool_call: CodexToolCall {
                    thread: params.thread_id,
                    call_id: params.call_id,
                },
                call: ToolCall {
                    name: params.tool,
                    arguments: params.arguments,
                },
            })))
        }
        (Some(_), Some(method)) => {
            bail!("Codex sent a request this connection doesn't answer: {method}")
        }
        (None, None) => {
            bail!("Codex sent a message that is neither a response nor a notification: {line}")
        }
    }
}

impl Drop for AppServer {
    fn drop(&mut self) {
        self.reader.abort();
        self.writer.abort();
    }
}

/// The `environments.toml` that makes the exec-server at `exec_server_url` the only environment
/// threads' commands and file operations go to: without `include_local = false`, Codex adds its
/// own machine to every resumed thread.
pub(super) fn environments(exec_server_url: &str) -> String {
    format!(
        "default = \"{WORKSPACE_ENVIRONMENT}\"\ninclude_local = false\n\n[[environments]]\n\
         id = \"{WORKSPACE_ENVIRONMENT}\"\nurl = \"{exec_server_url}\"\n"
    )
}

impl ModelProvider {
    /// The provider's name in Codex's configuration.
    fn name(&self) -> &'static str {
        match self {
            Self::Haas { .. } => HAAS_PROVIDER,
            Self::OpenAi => "openai",
        }
    }

    /// The configuration a thread on the provider runs with, which also leaves out the
    /// `request_user_input` tool.
    fn config(&self) -> Value {
        let mut config = json!({"tools.experimental_request_user_input.enabled": false});
        if let Self::Haas { url } = self {
            config[format!("model_providers.{HAAS_PROVIDER}.name")] = Value::from(HAAS_PROVIDER);
            config[format!("model_providers.{HAAS_PROVIDER}.base_url")] = Value::from(url.as_str());
            config[format!("model_providers.{HAAS_PROVIDER}.wire_api")] = Value::from("responses");
            config["web_search"] = Value::from("disabled");
        }
        config
    }
}
