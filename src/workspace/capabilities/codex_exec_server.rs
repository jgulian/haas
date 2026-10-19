//! The Codex exec-server capability: a server in the guest answers the workspace's operations
//! for Codex's exec-server, [`HANDLER`], so Codex's commands and file operations run there as
//! they would on Codex's own machine. Start at [`CodexExecServer`].
//!
//! The server is `codex_exec_server.py`, which answers the exec-server protocol itself rather
//! than running Codex, so the guest needs nothing beyond the guest contract's `python3`. The
//! capability starts it once the guest first boots, and it serves the guest channel named
//! [`HANDLER`]. It answers the methods Codex uses without capability flags, and reports every
//! flag off, so Codex never asks for the rest; those it answers with "method not found".
//!
//! # Messages
//! Each JSON-RPC message is one line of text, carried in [`Part`]s of at most [`PART_BYTES`], so
//! that a message of any size fits the channel's lines. Each part names the ID of the request it
//! belongs to, so the parts of concurrent requests may interleave. The host sends a request, with
//! a random ID; the guest sends back its response line, which holds the same ID.
//!
//! # Restores
//! The server is in the guest's memory, so a save captures it with its processes and the output
//! they buffered, and a restore brings it back. Only the host's end is new: each QEMU process's
//! launch declares the channel again and binds the workspace's [`CodexExecServerHandle`] to it,
//! and the restored server's channel connects to it as `channel.py` does after a restore's
//! transport reset. A request still unanswered at the save was asked on the old host's end and is
//! never answered there; its late answer can't match a new request, since IDs are random.
//!
//! Known gap: whether a save may hold a request that is still being answered is left to the
//! workspace's checkpoint semantics. Today none is, since the workspace answers one request at a
//! time and saves only between them.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::{process::Command, sync::oneshot, task::JoinHandle};
use tracing::{Instrument, info_span, instrument};

use super::{Capability, ResumeFrom};
use crate::{
    harness::codex::{exec_protocol::CodexRequest, exec_server::HANDLER},
    tools::{OperationRequest, WorkspaceResult},
    workspace::{
        channel::{ChannelEnd, ChannelSender, Connection},
        qemu::{GUEST_WORKSPACE, Guest, Qga, SnapshotPurpose, quote},
    },
};

/// The server, which the host runs in the guest with `python3 -c`.
const SERVER: &str = include_str!("codex_exec_server.py");

/// Where images install the guest channels' library, which the server imports.
///
/// Note: this repeats the directory of the image recipe's `CHANNEL_LIBRARY_PATH`, which is
/// private to the recipe.
const GUEST_LIBRARY: &str = "/usr/local/lib/haas";

/// The most bytes of a message's text one part from the host carries. Escaped as a JSON string
/// it at most doubles, which fits a channel line.
const PART_BYTES: usize = 256 * 1024;

/// The longest answer the host takes from the guest; a longer one answers its request with an
/// error.
const MAX_ANSWER_BYTES: usize = 256 * 1024 * 1024;

/// Why an operation found no answer: its VM stopped or broke the server's protocol.
const ENDED: &str = "The guest's Codex exec-server ended";

/// The Codex exec-server capability: a server in the guest answers the workspace's operations
/// for [`HANDLER`]. It starts once the guest first boots and lives in the guest's memory from
/// then on.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodexExecServer {}

/// What the Codex exec-server capability keeps in a save: nothing, since the server is in the
/// guest's memory.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CodexExecServerState {}

/// One part of a message's text, for the request with ID `id`; `last` ends the message.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Part {
    id: u64,
    text: String,
    last: bool,
}

/// Requests waiting for their answer's text, or an error, by the ID they were sent with.
/// `None` once the QEMU process's channel ended, so no request waits on it any more.
type Waiting = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<Result<String, String>>>>>>;

/// The host's handle on a workspace's exec-server, which its holder keeps across every QEMU
/// process it starts: each process's launch binds it to that process's channel.
#[derive(Clone, Default)]
pub(crate) struct CodexExecServerHandle {
    /// The current QEMU process's channel, or `None` before the first launch.
    connection: Arc<Mutex<Option<Connected>>>,
}

/// One QEMU process's channel to the server: where requests go, and who waits for answers.
#[derive(Clone)]
struct Connected {
    sender: ChannelSender,
    waiting: Waiting,
}

/// What the capability's launch started for one QEMU process: the task routing the guest's
/// answers to the requests waiting for them.
pub(crate) struct CodexExecServerLive {
    reader: JoinHandle<()>,
    waiting: Waiting,
}

impl CodexExecServerHandle {
    /// The guest server's answer to `operation`, whose body is a Codex exec-server request
    /// without its ID: [`WorkspaceResult::Operation`] holding the response without its ID,
    /// `{"result": …}` or `{"error": …}`, checked by [`CodexRequest::answer`], or
    /// [`WorkspaceResult::Error`] when the operation isn't for [`HANDLER`], no VM of this
    /// workspace runs the server, the body isn't a request, or the guest's answer isn't the
    /// request's. It waits as long as the server takes.
    ///
    /// Known gap: the workspace answers one request at a time, so a `process/read` that waits
    /// for a process's next output holds up every later request until the process prints,
    /// exits or closes.
    ///
    /// # Errors
    /// - The VM's channel ended before the answer came: the VM stopped, or its server broke the
    ///   protocol.
    #[instrument(skip_all)]
    pub(crate) async fn answer(&self, operation: OperationRequest) -> Result<WorkspaceResult> {
        let connected = self
            .connection
            .lock()
            .expect("No exec-server request panics while holding its connection")
            .clone();
        let Some(connected) = connected.filter(|_| operation.handler == HANDLER) else {
            return Ok(WorkspaceResult::Error(format!(
                "no handler {} runs in the guest",
                operation.handler
            )));
        };
        let request: CodexRequest = match serde_json::from_value(operation.body) {
            Ok(request) => request,
            Err(error) => {
                return Ok(WorkspaceResult::Error(format!(
                    "The operation isn't a Codex exec-server request: {error}"
                )));
            }
        };
        let text = match connected.ask(&request).await? {
            Ok(text) => text,
            Err(error) => return Ok(WorkspaceResult::Error(error)),
        };
        let answer = serde_json::from_str::<Map<String, Value>>(&text)
            .and_then(|mut response| {
                response.remove("id");
                request.answer(Value::Object(response))
            })
            .and_then(serde_json::to_value);

        Ok(match answer {
            Ok(answer) => WorkspaceResult::Operation(answer),
            Err(error) => WorkspaceResult::Error(format!(
                "The guest's Codex exec-server answered with something else: {error}"
            )),
        })
    }
}

impl Connected {
    /// Sends `request` under a random ID and waits for the text of the guest's answer, or for
    /// why it was refused.
    ///
    /// # Errors
    /// - As for [`CodexExecServerHandle::answer`].
    async fn ask(&self, request: &CodexRequest) -> Result<Result<String, String>> {
        // Codex reads IDs as signed 64-bit numbers.
        let id = fastrand::u64(1..=i64::MAX as u64);
        let (reply, answer) = oneshot::channel();
        self.waiting
            .lock()
            .expect("No exec-server request panics while holding the waiting requests")
            .as_mut()
            .context(ENDED)?
            .insert(id, reply);
        let text = serde_json::to_string(request).expect("A Codex request encodes as JSON");
        for part in parts(id, &text) {
            self.sender.send(&part).await?;
        }

        answer.await.ok().context(ENDED)
    }
}

impl Capability for CodexExecServer {
    /// Its server needs nothing from the others, and nothing it does is undone before a snapshot.
    const PRIORITY: i32 = 5;

    type Provider = ();

    type Live = CodexExecServerLive;

    type Handle = CodexExecServerHandle;

    type State = CodexExecServerState;

    /// Adds no devices: it declares the guest channel [`HANDLER`] on the VM's guest channels,
    /// binds `handle` to it, and starts the task routing the guest's answers.
    ///
    /// Launching the Codex exec-server capability, each time QEMU starts:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Launching the Codex exec-server capability
    ///     participant WS as Workspace service
    ///     loop each QEMU process started with the Codex exec-server capability
    ///         %% span: capabilities::launch > codex_exec_server::launch
    ///         WS->>WS: declare the server's guest channel, bind the workspace's handle to it and start routing its answers [takes {{codex_exec_server::launch}}]
    ///     end
    /// ```
    #[instrument(skip_all)]
    fn launch(
        &self,
        _provider: &(),
        handle: &CodexExecServerHandle,
        _command: &mut Command,
        channels: &Connection,
    ) -> Result<CodexExecServerLive> {
        let end = channels.declare(HANDLER);
        let waiting: Waiting = Arc::new(Mutex::new(Some(HashMap::new())));
        *handle
            .connection
            .lock()
            .expect("No exec-server request panics while holding its connection") =
            Some(Connected {
                sender: end.sender(),
                waiting: waiting.clone(),
            });
        let reader = tokio::spawn(route_answers(end, waiting.clone()));

        Ok(CodexExecServerLive { reader, waiting })
    }

    /// After a boot, starts the server in the guest, as the guest user, answering for the
    /// workspace directory. Any other resume finds it in the guest's memory.
    ///
    /// Resuming the Codex exec-server capability, each time the guest becomes runnable:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Resuming the Codex exec-server capability
    ///     participant WS as Workspace service
    ///     participant G as Guest
    ///     loop each time a guest with the Codex exec-server capability becomes runnable
    ///         %% span: capabilities::after_resume > codex_exec_server::after_resume
    ///         WS->>WS: resume the Codex exec-server capability [takes {{codex_exec_server::after_resume}}]
    ///         opt the guest first answers after a build
    ///             %% span: codex_exec_server::after_resume > codex_exec_server::start_server
    ///             WS->>G: start the server [takes {{codex_exec_server::start_server}}]
    ///         end
    ///     end
    /// ```
    ///
    /// # Errors
    /// - The guest fails to start the server.
    #[instrument(skip_all)]
    async fn after_resume(
        &self,
        _provider: &(),
        _live: &mut CodexExecServerLive,
        from: ResumeFrom,
        _state: CodexExecServerState,
        _qga: &Qga,
        guest: &Guest,
    ) -> Result<()> {
        if from != ResumeFrom::Boot {
            return Ok(());
        }

        let command = format!(
            "PYTHONPATH={GUEST_LIBRARY} nohup python3 -B -c {} {GUEST_WORKSPACE} \
             </dev/null >/dev/null 2>&1 &",
            quote(SERVER)
        );
        let started = guest
            .exec(&command)
            .instrument(info_span!("start_server"))
            .await?;
        ensure!(
            started.success(),
            "The Codex exec-server didn't start: {}",
            started.stderr
        );

        Ok(())
    }

    /// Detaches nothing, whatever the snapshot is for, and keeps nothing for the save: the
    /// server and the requests it is still answering stay in the guest's memory.
    ///
    /// Preparing the Codex exec-server capability for a snapshot, before each one:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Preparing the Codex exec-server capability for a snapshot
    ///     participant WS as Workspace service
    ///     loop each snapshot of a guest with the Codex exec-server capability
    ///         %% span: capabilities::before_snapshot > codex_exec_server::before_snapshot
    ///         WS->>WS: detach nothing [takes {{codex_exec_server::before_snapshot}}]
    ///     end
    /// ```
    #[instrument(skip_all)]
    async fn before_snapshot(
        &self,
        _live: &mut CodexExecServerLive,
        _purpose: SnapshotPurpose,
        _qga: &Qga,
        _guest: &Guest,
    ) -> Result<CodexExecServerState> {
        Ok(CodexExecServerState {})
    }

    /// Stops routing answers, so every request still waiting on this QEMU process fails.
    ///
    /// Closing the Codex exec-server capability, each time QEMU stops:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Closing the Codex exec-server capability
    ///     participant WS as Workspace service
    ///     loop each QEMU process with the Codex exec-server capability that stops
    ///         %% span: capabilities::close > codex_exec_server::close
    ///         WS->>WS: stop routing the server's answers and fail the requests still waiting [takes {{codex_exec_server::close}}]
    ///     end
    /// ```
    #[instrument(skip_all)]
    async fn close(live: CodexExecServerLive) -> Result<()> {
        live.reader.abort();
        end_waiting(&live.waiting);

        Ok(())
    }
}

/// `text`, the message for the request `id`, in parts of at most [`PART_BYTES`], each cut at a
/// character boundary.
fn parts(id: u64, text: &str) -> Vec<Part> {
    let mut parts = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let mut cut = rest.len().min(PART_BYTES);
        while !rest.is_char_boundary(cut) {
            cut -= 1;
        }
        let (part, after) = rest.split_at(cut);
        rest = after;
        parts.push(Part {
            id,
            text: part.to_owned(),
            last: rest.is_empty(),
        });
    }

    parts
}

/// Gives each request in `waiting` the text of its answer as the guest's parts on `end`
/// complete it, until the channel ends or the guest sends something that isn't a [`Part`];
/// then fails every request still waiting.
async fn route_answers(mut end: ChannelEnd, waiting: Waiting) {
    let mut texts: HashMap<u64, String> = HashMap::new();
    loop {
        let part: Part = match end.receive().await {
            Ok(part) => part,
            Err(error) => {
                tracing::warn!("{ENDED}: {error:#}");
                break;
            }
        };
        let waited = waiting
            .lock()
            .expect("No exec-server request panics while holding the waiting requests")
            .as_ref()
            .is_some_and(|waiting| waiting.contains_key(&part.id));
        if !waited {
            // An answer to a request asked before a restore, or that the guest made up.
            continue;
        }
        let text = texts.entry(part.id).or_default();
        text.push_str(&part.text);
        let answer = if text.len() > MAX_ANSWER_BYTES {
            Err(format!(
                "Codex's exec-server in the guest answered with more than {MAX_ANSWER_BYTES} bytes"
            ))
        } else if part.last {
            Ok(texts
                .remove(&part.id)
                .expect("The part's text was just added"))
        } else {
            continue;
        };
        texts.remove(&part.id);
        let reply = waiting
            .lock()
            .expect("No exec-server request panics while holding the waiting requests")
            .as_mut()
            .and_then(|waiting| waiting.remove(&part.id));
        if let Some(reply) = reply {
            // Fails only once the request stopped waiting.
            let _ = reply.send(answer);
        }
    }
    end_waiting(&waiting);
}

/// Fails every request in `waiting`, and every later one, by dropping their replies.
fn end_waiting(waiting: &Waiting) {
    waiting
        .lock()
        .expect("No exec-server request panics while holding the waiting requests")
        .take();
}
