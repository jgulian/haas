//! Rebuilding a tree of Codex threads from the log. Each thread's rollout lines are written back
//! where Codex keeps them and the thread is resumed, so Codex holds exactly what the log does.
//!
//! A log that ends mid-turn is first made consistent: a tool call whose result is in the log gets
//! its output, appended the way Codex writes it, and so does a [`view_image`] call, which only
//! reads and so is read again. An `apply_patch` call is told its write failed partway, since its
//! file operations aren't atomic. Any other call is left for Codex, which tells the model it was
//! aborted. Codex never continues a turn it resumes, so the thread then starts a turn of its own
//! with no input, which gives the model the history as it stands and which [`Rollouts`] records
//! as the same turn going on. The appended lines come out of the returned [`Rollouts`] first, to
//! be logged like every other line. Start at [`rebuild`].
#[cfg(test)]
mod tests;
mod view_image;

use std::{
    collections::{HashMap, HashSet},
    fs::OpenOptions,
    io::Write,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};

use super::{
    CodexToolCall,
    app_server::AppServer,
    exec_server::{ProcessEnd, WorkspaceCalls},
    rollout::Rollouts,
};
use crate::{
    database::EventId,
    file_store::FileStore,
    harness::contract::{LogEntry, LogRow, Request, Response, ToolResult},
};

/// One thread's rollout file as its log holds it.
struct LoggedRollout {
    thread: String,
    /// The model of the thread's latest turn.
    model: String,
    /// The workspace directory the thread works in.
    workdir: String,
    path: PathBuf,
    lines: Vec<Value>,
    /// The tool calls of the turn the log ends in that have no output line, in order. Empty when
    /// the log doesn't end mid-turn.
    unanswered: Vec<UnansweredCall>,
    /// Whether the log ends mid-turn, so the thread goes on with a turn of its own.
    continues: bool,
}

/// What a rebuild tells the model of an `apply_patch` call that has no output line, in the shape
/// Codex gives a patch whose write failed partway, which leaves the files it wrote changed.
///
/// Known gap: the patch's file operations were cut off somewhere unknown, so which of its files
/// were changed isn't known, and Codex itself would name the file it failed to write. The model
/// is only told that some of the files may already be changed.
const INTERRUPTED_PATCH: &str = "Exit code: 1\nWall time: 0 seconds\nOutput:\nFailed to write \
                                 the patch's files: it was interrupted, and some of them may \
                                 already be changed.\n";

/// A tool call without an output line that a rebuild can give one.
#[derive(Debug, PartialEq)]
enum UnansweredCall {
    /// Its result is in the log, as the output Codex would have written for it.
    Answered { call_id: String, output: String },
    /// A `view_image` of `path`.
    ViewImage { call_id: String, path: String },
    /// An `apply_patch`.
    ApplyPatch { call_id: String },
}

/// Rebuilds the threads whose logs are `threads`, parents before their children, in the fresh
/// `codex_home`, and continues each one the log ends mid-turn. Their model calls go to
/// `model_provider_url` and their commands to the exec-server at `exec_server_url`, whose
/// `workspace` caller reads the images of unanswered `view_image` calls, through `file_store`;
/// its owner answers those reads while this waits.
///
/// # Errors
/// The rollout files can't be written or watched, or Codex can't start or resume a thread.
pub(super) async fn rebuild(
    codex: &Path,
    codex_home: &Path,
    exec_server_url: &str,
    workspace: &WorkspaceCalls,
    file_store: &dyn FileStore,
    model_provider_url: &str,
    threads: &[&[LogRow]],
) -> Result<(AppServer, Rollouts)> {
    let sessions = codex_home.join("sessions");
    let rollouts: Vec<LoggedRollout> = threads
        .iter()
        .map(|rows| LoggedRollout::from_log(rows, &sessions))
        .collect();
    std::fs::create_dir_all(&sessions).with_context(|| format!("create {}", sessions.display()))?;
    for rollout in &rollouts {
        std::fs::create_dir_all(rollout.path.parent().expect("a rollout file is in a day"))?;
        append(&rollout.path, &rollout.lines)?;
    }
    // Watched after the logged lines are written and before the appended ones, so that only the
    // appended ones come out of it.
    let watch = Rollouts::watch(&sessions)?;
    for rollout in &rollouts {
        let mut ordinal = rollout
            .lines
            .last()
            .expect("the log holds the session_meta")["ordinal"]
            .as_u64()
            .expect("a rollout line has its ordinal");
        let mut appended = Vec::new();
        for call in &rollout.unanswered {
            let (kind, call_id, output) = match call {
                UnansweredCall::Answered { call_id, output } => {
                    ("function_call_output", call_id, Value::from(output.clone()))
                }
                UnansweredCall::ViewImage { call_id, path } => (
                    "function_call_output",
                    call_id,
                    view_image::output(path, &rollout.workdir, workspace, file_store).await,
                ),
                UnansweredCall::ApplyPatch { call_id } => (
                    "custom_tool_call_output",
                    call_id,
                    Value::from(INTERRUPTED_PATCH),
                ),
            };
            ordinal += 1;
            appended.push(json!({
                "timestamp": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
                "ordinal": ordinal,
                "type": "response_item",
                "payload": {"type": kind, "call_id": call_id, "output": output},
            }));
        }
        append(&rollout.path, &appended)?;
    }

    let mut app_server = AppServer::start(codex, codex_home, exec_server_url).await?;
    for rollout in &rollouts {
        app_server
            .resume_thread(
                &rollout.thread,
                &rollout.path,
                &rollout.model,
                model_provider_url,
            )
            .await?;
    }
    for rollout in rollouts.iter().filter(|rollout| rollout.continues) {
        app_server.start_turn(&rollout.thread, None).await?;
    }
    Ok((app_server, watch))
}

impl LoggedRollout {
    /// The rollout of the thread whose log is `rows`, kept under `sessions`.
    fn from_log(rows: &[LogRow], sessions: &Path) -> Self {
        let mut lines = Vec::new();
        let mut tool_calls = HashMap::new();
        let mut outputs = HashMap::new();
        for row in rows {
            match &row.entry {
                LogEntry::Log {
                    native: Some(line), ..
                } => lines.push(line.clone()),
                LogEntry::Request {
                    request: Request::Workspace(_) | Request::Client(_),
                    native,
                } if !native.is_null() => {
                    let tool_call: CodexToolCall = serde_json::from_value(native.clone())
                        .expect("a Codex tool request's native is its tool call");
                    tool_calls.insert(row.id, tool_call.call_id);
                }
                LogEntry::Response {
                    response,
                    responds_to: Some(request),
                } => {
                    if let Some(call_id) = tool_calls.get(request) {
                        outputs.insert(call_id.clone(), tool_output(response, row.id));
                    }
                }
                _ => {}
            }
        }

        let session_meta = lines
            .first()
            .expect("a logged rollout starts with its session_meta");
        let thread = session_meta["payload"]["id"]
            .as_str()
            .expect("a session_meta names its thread")
            .to_owned();
        let workdir = session_meta["payload"]["cwd"]
            .as_str()
            .expect("a session_meta names its thread's directory")
            .to_owned();
        let path = rollout_path(sessions, session_meta, &thread);
        let mut model = None;
        let mut turn_is_open = false;
        let mut calls = Vec::new();
        let mut answered_calls = HashSet::new();
        for line in &lines {
            let payload = &line["payload"];
            match (line["type"].as_str(), payload["type"].as_str()) {
                (Some("turn_context"), _) => model = payload["model"].as_str(),
                (Some("event_msg"), Some("task_started")) => turn_is_open = true,
                (Some("event_msg"), Some("task_complete" | "turn_aborted")) => {
                    turn_is_open = false;
                }
                (Some("response_item"), Some("function_call" | "custom_tool_call")) => {
                    calls.push(payload);
                }
                (
                    Some("response_item"),
                    Some("function_call_output" | "custom_tool_call_output"),
                ) => {
                    answered_calls.insert(
                        payload["call_id"]
                            .as_str()
                            .expect("an output names its call"),
                    );
                }
                _ => {}
            }
        }

        let mut unanswered = Vec::new();
        for call in calls.into_iter().filter(|_| turn_is_open) {
            let call_id = call["call_id"].as_str().expect("a tool call has its ID");
            if answered_calls.contains(call_id) {
                continue;
            }
            if let Some(output) = outputs.remove(call_id) {
                unanswered.push(UnansweredCall::Answered {
                    call_id: call_id.to_owned(),
                    output,
                });
            } else if call["type"] == "custom_tool_call" && call["name"] == "apply_patch" {
                unanswered.push(UnansweredCall::ApplyPatch {
                    call_id: call_id.to_owned(),
                });
            } else if call["name"] == "view_image" {
                // A call whose arguments name no path is left to Codex.
                let arguments: Value = call["arguments"]
                    .as_str()
                    .and_then(|arguments| serde_json::from_str(arguments).ok())
                    .unwrap_or_default();
                if let Some(path) = arguments["path"].as_str() {
                    unanswered.push(UnansweredCall::ViewImage {
                        call_id: call_id.to_owned(),
                        path: path.to_owned(),
                    });
                }
            }
        }

        Self {
            model: model
                .expect("a thread's rollout has a turn context")
                .to_owned(),
            continues: turn_is_open,
            thread,
            workdir,
            path,
            lines,
            unanswered,
        }
    }
}

/// The output Codex gives the model for a tool call that `response`, the row `row`, answers. A
/// command's is formatted and truncated as Codex's `exec_command` does it, except that Codex's
/// chunk IDs are random and this one is the row's, and that the wall time is the workspace's
/// rather than Codex's.
fn tool_output(response: &Response, row: EventId) -> String {
    match response {
        Response::Workspace { result, .. } => {
            let end = ProcessEnd::from(result.clone());
            format!(
                "Chunk ID: {:06x}\nWall time: {:.4} seconds\nProcess exited with code {}\n\
                 Original token count: {}\nOutput:\n{}",
                row.0 & 0xff_ffff,
                end.wall_time_ms as f64 / 1000.0,
                end.exit_code,
                tokens(end.output.len()),
                truncated_like_codex(&end.output),
            )
        }
        Response::Client(ToolResult::Output(text) | ToolResult::Error(text)) => text.clone(),
        other => panic!("a tool call was answered with {other:?}"),
    }
}

/// How many tokens Codex counts `bytes` bytes of text as: four bytes a token.
fn tokens(bytes: usize) -> usize {
    bytes.div_ceil(4)
}

/// A command's `output` as Codex shows it to the model, measured against Codex 0.163. Codex keeps
/// the first and last 1 MiB of what a process prints, marking the bytes it drops. Output over
/// 10,000 tokens then keeps its first and last 20,000 bytes, with a warning and a marker for the
/// tokens between.
fn truncated_like_codex(output: &str) -> String {
    const KEPT_TOKENS: usize = 10_000;
    const KEPT_BYTES_AT_EACH_END: usize = 20_000;
    const PROCESS_BUFFER_BYTES: usize = 1024 * 1024;

    let original_tokens = tokens(output.len());
    if original_tokens <= KEPT_TOKENS {
        return output.to_owned();
    }
    let (summary, buffered_bytes) = match output.len().checked_sub(PROCESS_BUFFER_BYTES) {
        Some(dropped) if dropped > 0 => {
            let marker = format!("... {dropped} bytes omitted ...");
            // The marker sits in the buffer, on a line of its own.
            let buffered_bytes = PROCESS_BUFFER_BYTES + marker.len() + 1;
            (marker, buffered_bytes)
        }
        _ => (
            format!("Total output lines: {}", output.lines().count()),
            output.len(),
        ),
    };
    let mut head_end = KEPT_BYTES_AT_EACH_END;
    while !output.is_char_boundary(head_end) {
        head_end -= 1;
    }
    let mut tail_start = output.len() - KEPT_BYTES_AT_EACH_END;
    while !output.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    format!(
        "Warning: truncated output (original token count: {original_tokens})\n{summary}\n\n{}\
         …{} tokens truncated…{}",
        &output[..head_end],
        tokens(buffered_bytes) - KEPT_TOKENS,
        &output[tail_start..],
    )
}

/// Where Codex keeps `thread`'s rollout file under `sessions`: in a directory for the day the
/// thread started, named for when it started, both as its `session_meta` records it.
fn rollout_path(sessions: &Path, session_meta: &Value, thread: &str) -> PathBuf {
    let started: DateTime<Utc> = session_meta["payload"]["timestamp"]
        .as_str()
        .and_then(|timestamp| timestamp.parse().ok())
        .expect("a session_meta records when its thread started");
    sessions
        .join(started.format("%Y/%m/%d").to_string())
        .join(format!(
            "rollout-{}-{thread}.jsonl",
            started.format("%Y-%m-%dT%H-%M-%S")
        ))
}

/// Appends `lines` to the file at `path`, one JSON object a line.
fn append(path: &Path, lines: &[Value]) -> Result<()> {
    let mut text = String::new();
    for line in lines {
        text.push_str(&line.to_string());
        text.push('\n');
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut file| file.write_all(text.as_bytes()))
        .with_context(|| format!("write {}", path.display()))
}
