//! The app-server protocol, as the harness manager speaks it to `codex app-server` over its stdio:
//! JSON-RPC without the `jsonrpc` field, one message per line. Start at [`AppServer::start`].

use std::{collections::VecDeque, path::Path, process::Stdio};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
};

use super::CodexToolCall;
use crate::{
    harness::contract::{ToolDefinition, ToolResult},
    tools::ToolCall,
};

/// The name threads' model provider has in Codex's configuration.
const MODEL_PROVIDER: &str = "haas";

/// The ID of the environment threads' commands and file operations run in.
const WORKSPACE_ENVIRONMENT: &str = "workspace";

/// A running `codex app-server`. Owns the process, killed on drop.
pub(super) struct AppServer {
    child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
    /// The ID of the next request.
    next_id: u64,
    /// Messages read while waiting for a response, oldest first.
    unread: VecDeque<CodexMessage>,
}

/// What Codex sends that isn't the answer to one of our requests.
#[derive(Debug)]
pub(super) enum CodexMessage {
    Notification(Notification),
    /// A call to one of the thread's own tools, which Codex waits on until
    /// [`AppServer::answer_tool_call`] answers it.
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

/// A message from Codex. Codex sends requests of its own for approvals, which threads ask for
/// none of, and for dynamic tools.
enum Message {
    Response { id: Value, result: Result<Value> },
    FromCodex(CodexMessage),
}

impl AppServer {
    /// Starts `codex app-server` with the existing `codex_home` as its home, and opens the
    /// connection. Threads' commands and file operations go to the exec-server at
    /// `exec_server_url`, the only environment Codex is given: without `include_local = false`,
    /// Codex adds its own machine to every resumed thread.
    ///
    /// # Errors
    /// Codex's environments can't be written, or Codex can't start or doesn't answer
    /// `initialize`.
    pub(super) async fn start(
        codex: &Path,
        codex_home: &Path,
        exec_server_url: &str,
    ) -> Result<Self> {
        let environments = codex_home.join("environments.toml");
        let toml = format!(
            "default = \"{WORKSPACE_ENVIRONMENT}\"\ninclude_local = false\n\n[[environments]]\n\
             id = \"{WORKSPACE_ENVIRONMENT}\"\nurl = \"{exec_server_url}\"\n"
        );
        std::fs::write(&environments, toml)
            .with_context(|| format!("write {}", environments.display()))?;
        let mut child = Command::new(codex)
            .arg("app-server")
            .env("CODEX_HOME", codex_home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("start {}", codex.display()))?;
        let stdin = child.stdin.take().expect("stdin is piped");
        let stdout = BufReader::new(child.stdout.take().expect("stdout is piped")).lines();
        let mut server = Self {
            child,
            stdin,
            stdout,
            next_id: 0,
            unread: VecDeque::new(),
        };

        // A thread's `environments` are experimental.
        let params = json!({
            "clientInfo": {"name": "haas", "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"experimentalApi": true},
        });
        server.request("initialize", params).await?;
        server.send(&json!({"method": "initialized"})).await?;
        Ok(server)
    }

    /// Starts a thread on `model`, working in the workspace's `workdir`, and returns its ID. Its
    /// model calls go to the Responses API at `model_provider_url`, its commands and file
    /// operations to the workspace, and calls to its own `tools` come back as
    /// [`CodexMessage::ToolCall`]. It asks for no approvals, since nothing would give them, runs
    /// commands without Codex's sandbox, since the microVM is the boundary, and has no
    /// `request_user_input` tool.
    ///
    /// # Errors
    /// Codex refuses the thread, or its answer has no thread ID.
    pub(super) async fn start_thread(
        &mut self,
        model: &str,
        workdir: &str,
        tools: &[ToolDefinition],
        model_provider_url: &str,
    ) -> Result<String> {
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
        let params = json!({
            "model": model,
            "modelProvider": MODEL_PROVIDER,
            "cwd": workdir,
            "environments": [{"environmentId": WORKSPACE_ENVIRONMENT, "cwd": workdir}],
            "approvalPolicy": "never",
            "sandbox": "danger-full-access",
            "config": model_provider_config(model_provider_url),
            "dynamicTools": tools,
        });
        let started = self.request("thread/start", params).await?;
        let Some(thread) = started["thread"]["id"].as_str() else {
            bail!("Codex started a thread without an ID: {started}");
        };
        Ok(thread.to_owned())
    }

    /// Resumes `thread` from its rollout file at `path`, on `model`, which Codex would otherwise
    /// swap for its default. Everything else [`Self::start_thread`] set is in the file, except
    /// where its model calls go, which is `model_provider_url` again.
    ///
    /// # Errors
    /// Codex refuses to resume it.
    pub(super) async fn resume_thread(
        &mut self,
        thread: &str,
        path: &Path,
        model: &str,
        model_provider_url: &str,
    ) -> Result<()> {
        let params = json!({
            "threadId": thread,
            "path": path,
            "model": model,
            "modelProvider": MODEL_PROVIDER,
            "config": model_provider_config(model_provider_url),
        });
        self.request("thread/resume", params).await?;
        Ok(())
    }

    /// Starts a turn on the idle `thread` with the user's `text`, and returns the turn's ID.
    /// Without `text`, the model picks up from the thread's history as it stands.
    ///
    /// # Errors
    /// Codex refuses the turn, or its answer has no turn ID.
    pub(super) async fn start_turn(&mut self, thread: &str, text: Option<&str>) -> Result<String> {
        let input = match text {
            Some(text) => json!([{"type": "text", "text": text}]),
            None => json!([]),
        };
        let params = json!({"threadId": thread, "input": input});
        let started = self.request("turn/start", params).await?;
        let Some(turn) = started["turn"]["id"].as_str() else {
            bail!("Codex started a turn without an ID: {started}");
        };
        Ok(turn.to_owned())
    }

    /// The next message from Codex. Cancel safe.
    ///
    /// # Errors
    /// Codex exited, or sent something this connection doesn't expect.
    pub(super) async fn next_message(&mut self) -> Result<CodexMessage> {
        if let Some(message) = self.unread.pop_front() {
            return Ok(message);
        }
        match self.read().await? {
            Message::FromCodex(message) => Ok(message),
            Message::Response { id, .. } => bail!("Codex answered request {id}, which is not open"),
        }
    }

    /// Gives the model `result` as `call`'s output.
    ///
    /// # Errors
    /// Codex can't be written to.
    pub(super) async fn answer_tool_call(
        &mut self,
        call: DynamicToolCall,
        result: ToolResult,
    ) -> Result<()> {
        let (text, success) = match result {
            ToolResult::Output(text) => (text, true),
            ToolResult::Error(text) => (text, false),
        };
        let answer = json!({
            "contentItems": [{"type": "inputText", "text": text}],
            "success": success,
        });
        self.send(&json!({"id": call.request_id, "result": answer}))
            .await
    }

    /// Sends a request and waits for its answer, keeping the messages that come first.
    async fn request(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id;
        self.next_id += 1;
        self.send(&json!({"id": id, "method": method, "params": params}))
            .await?;
        loop {
            match self.read().await? {
                Message::FromCodex(message) => self.unread.push_back(message),
                Message::Response {
                    id: answered,
                    result,
                } if answered == id => return result.context(method.to_owned()),
                Message::Response { id: answered, .. } => {
                    bail!("Codex answered request {answered} while {id} was open")
                }
            }
        }
    }

    async fn send(&mut self, message: &Value) -> Result<()> {
        let mut line = serde_json::to_vec(message)?;
        line.push(b'\n');
        self.stdin
            .write_all(&line)
            .await
            .context("write to Codex")?;
        Ok(())
    }

    /// Reads the next message. Cancel safe: a line is read whole or not at all.
    async fn read(&mut self) -> Result<Message> {
        let Some(line) = self.stdout.next_line().await.context("read from Codex")? else {
            let status = self.child.wait().await.context("wait for Codex")?;
            bail!("Codex exited ({status})");
        };
        let raw: RawMessage = serde_json::from_str(&line)
            .with_context(|| format!("parse Codex's message {line:?}"))?;
        match (raw.id, raw.method) {
            (Some(id), None) => {
                let result = match raw.error {
                    Some(error) => Err(anyhow::anyhow!("Codex refused it: {error}")),
                    None => Ok(raw.result.unwrap_or(Value::Null)),
                };
                Ok(Message::Response { id, result })
            }
            (None, Some(method)) => Ok(Message::FromCodex(CodexMessage::Notification(
                Notification {
                    method,
                    params: raw.params,
                },
            ))),
            (Some(request_id), Some(method)) if method == "item/tool/call" => {
                let params: ToolCallParams =
                    serde_json::from_value(raw.params).context("parse Codex's item/tool/call")?;
                Ok(Message::FromCodex(CodexMessage::ToolCall(
                    DynamicToolCall {
                        request_id,
                        tool_call: CodexToolCall {
                            thread: params.thread_id,
                            call_id: params.call_id,
                        },
                        call: ToolCall {
                            name: params.tool,
                            arguments: params.arguments,
                        },
                    },
                )))
            }
            (Some(_), Some(method)) => {
                bail!("Codex sent a request this connection doesn't answer: {method}")
            }
            (None, None) => {
                bail!("Codex sent a message that is neither a response nor a notification: {line}")
            }
        }
    }
}

/// The configuration that sends a thread's model calls to the Responses API at `url`, and leaves
/// out the `request_user_input` tool.
fn model_provider_config(url: &str) -> Value {
    json!({
        format!("model_providers.{MODEL_PROVIDER}.name"): MODEL_PROVIDER,
        format!("model_providers.{MODEL_PROVIDER}.base_url"): url,
        format!("model_providers.{MODEL_PROVIDER}.wire_api"): "responses",
        "tools.experimental_request_user_input.enabled": false,
    })
}
