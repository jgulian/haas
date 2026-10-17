//! A JSON-RPC client for `codex app-server` over stdio. Notifications and server requests are
//! routed to the thread they name.

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    ffi::OsString,
    path::Path,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::timing::CODEX_CALL_TIMEOUT;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};
use tracing::instrument;

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, Value>>>>>;
type Threads = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<Incoming>>>>;
type Stdin = Arc<tokio::sync::Mutex<ChildStdin>>;

pub(super) struct AppServer {
    // Tokio terminates the process when this owned handle is dropped.
    _process: Child,
    stdin: Stdin,
    next_id: AtomicU64,
    pending: Pending,
    threads: Threads,
    reader: JoinHandle<()>,
}

/// A message from the app-server about one thread.
pub(super) enum Incoming {
    Notification { method: String, params: Value },
    Request { id: Value, method: String },
}

/// The messages about one thread, until this is dropped.
pub(super) struct ThreadEvents {
    thread_id: String,
    threads: Threads,
    receiver: mpsc::UnboundedReceiver<Incoming>,
}

impl AppServer {
    /// Launch `codex app-server` with `args` and complete the initialize handshake.
    pub(super) async fn start(binary: &Path, args: Vec<OsString>, home: &Path) -> Result<Self, ()> {
        let mut process = Command::new(binary)
            .arg("app-server")
            .args(args)
            .env("CODEX_HOME", home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| tracing::error!("Launch Codex: {error}"))?;
        let stdin: Stdin = Arc::new(tokio::sync::Mutex::new(process.stdin.take().ok_or(())?));
        let stdout = process.stdout.take().ok_or(())?;
        let pending = Pending::default();
        let threads = Threads::default();
        let reader = tokio::spawn(read(
            BufReader::new(stdout),
            stdin.clone(),
            pending.clone(),
            threads.clone(),
        ));
        let server = Self {
            _process: process,
            stdin,
            next_id: AtomicU64::new(0),
            pending,
            threads,
            reader,
        };

        server
            .call(
                "initialize",
                json!({
                    "clientInfo": { "name": "haas", "title": null, "version": env!("CARGO_PKG_VERSION") },
                    "capabilities": { "experimentalApi": true, "requestAttestation": false },
                }),
            )
            .await?;
        server.send(json!({ "method": "initialized" })).await?;
        Ok(server)
    }

    #[instrument(skip_all)]
    pub(super) async fn call(&self, method: &str, params: Value) -> Result<Value, ()> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        self.pending
            .lock()
            .expect("codex pending lock")
            .insert(id, sender);
        self.send(json!({ "id": id, "method": method, "params": params }))
            .await?;
        match timeout(CODEX_CALL_TIMEOUT, receiver).await {
            Ok(Ok(Ok(result))) => Ok(result),
            Ok(Ok(Err(error))) => {
                tracing::error!("Codex {method} failed: {error}");
                Err(())
            }
            Ok(Err(_)) => {
                tracing::error!("Codex exited during {method}");
                Err(())
            }
            Err(_) => {
                self.pending.lock().expect("codex pending lock").remove(&id);
                tracing::error!("Codex {method} timed out");
                Err(())
            }
        }
    }

    /// Answer a server request with an error.
    pub(super) async fn refuse(&self, id: Value, message: &str) -> Result<(), ()> {
        self.send(json!({ "id": id, "error": { "code": -32000, "message": message } }))
            .await
    }

    /// Route messages about `thread_id` to the returned receiver.
    pub(super) fn subscribe(&self, thread_id: &str) -> ThreadEvents {
        let (sender, receiver) = mpsc::unbounded_channel();
        self.threads
            .lock()
            .expect("codex threads lock")
            .insert(thread_id.to_owned(), sender);
        ThreadEvents {
            thread_id: thread_id.to_owned(),
            threads: self.threads.clone(),
            receiver,
        }
    }

    async fn send(&self, message: Value) -> Result<(), ()> {
        write(&self.stdin, &message).await
    }
}

impl Drop for AppServer {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

impl ThreadEvents {
    pub(super) async fn next(&mut self) -> Option<Incoming> {
        self.receiver.recv().await
    }
}

impl Drop for ThreadEvents {
    fn drop(&mut self) {
        self.threads
            .lock()
            .expect("codex threads lock")
            .remove(&self.thread_id);
    }
}

async fn write(stdin: &Stdin, message: &Value) -> Result<(), ()> {
    let mut line = message.to_string();
    line.push('\n');
    stdin
        .lock()
        .await
        .write_all(line.as_bytes())
        .await
        .map_err(|error| tracing::error!("Write to Codex: {error}"))
}

async fn read(
    stdout: BufReader<tokio::process::ChildStdout>,
    stdin: Stdin,
    pending: Pending,
    threads: Threads,
) {
    let mut lines = stdout.lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            tracing::warn!("Codex wrote a line that is not JSON: {line}");
            continue;
        };
        let method = message["method"].as_str().map(str::to_owned);
        let id = message.get("id").cloned();
        match (method, id) {
            (None, Some(id)) => {
                let sender = id
                    .as_u64()
                    .and_then(|id| pending.lock().expect("codex pending lock").remove(&id));
                if let Some(sender) = sender {
                    let result = match message.get("error") {
                        Some(error) => Err(error.clone()),
                        None => Ok(message["result"].clone()),
                    };
                    let _ = sender.send(result);
                }
            }
            (Some(method), id) => {
                let params = message["params"].clone();
                let thread = params["threadId"].as_str().and_then(|thread| {
                    threads
                        .lock()
                        .expect("codex threads lock")
                        .get(thread)
                        .cloned()
                });
                let incoming = match id.clone() {
                    Some(id) => Incoming::Request { id, method },
                    None => Incoming::Notification { method, params },
                };
                let unrouted = match thread {
                    Some(thread) => thread.send(incoming).err().map(|error| error.0),
                    None => Some(incoming),
                };
                // A request nobody waits for would stall Codex, so refuse it.
                if let Some(Incoming::Request { id, method }) = unrouted {
                    let refusal = json!({
                        "id": id,
                        "error": { "code": -32000, "message": format!("HaaS does not serve {method}") },
                    });
                    let _ = write(&stdin, &refusal).await;
                }
            }
            (None, None) => {}
        }
    }
    // Wake every caller still waiting; their calls fail.
    pending.lock().expect("codex pending lock").clear();
}
