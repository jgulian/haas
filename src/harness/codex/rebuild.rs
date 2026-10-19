//! Rebuilding a tree of Codex threads from the log. Each thread's rollout lines are written back
//! where Codex keeps them and the thread is resumed, so Codex holds exactly what the log does.
//!
//! A log that ends mid-turn is first made consistent: a tool call whose result is in the log gets
//! its output, appended the way Codex writes it. A command's result is in the log once a read of
//! its process saw it exit. A call with no result in the log is left for
//! Codex, which tells the model it was aborted. Codex never continues a turn it resumes, so the
//! thread then starts a turn of its own with no input, which gives the model the history as it
//! stands and which [`Rollouts`] records as the same turn going on. The appended lines come out of
//! the returned [`Rollouts`] first, to be logged like every other line. Start at [`rebuild`].
//!
//! Known gap: an appended output is HaaS's copy of what Codex would have written, not Codex's
//! own. A command's differs in its chunk ID and wall time, and every appended output is logged as
//! a success, since Codex marks a failed call on a line HaaS can't write. Only `exec_command` and
//! dynamic tools get one: any other call cut off mid-turn, such as `apply_patch` or `view_image`,
//! is told it was aborted, even though some of what it did may have happened.
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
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
    exec_protocol::{CodexAnswer, CodexRequest, CodexResult, ProcessReadResult},
    rollout::Rollouts,
};
use crate::{
    database::EventId,
    harness::contract::{LogEntry, LogRow, Request, Response, ToolResult},
    tools::{WorkspaceRequest, WorkspaceResult, WorkspaceTool},
};

/// One thread's rollout file as its log holds it, and the lines that make it consistent.
struct LoggedRollout {
    thread: String,
    /// The model of the thread's latest turn.
    model: String,
    path: PathBuf,
    lines: Vec<Value>,
    appended: Vec<Value>,
    /// Whether the log ends mid-turn, so the thread goes on with a turn of its own.
    continues: bool,
}

/// Rebuilds the threads whose logs are `threads`, parents before their children, in the fresh
/// `codex_home`, and continues each one the log ends mid-turn. Their model calls go to
/// `model_provider_url` and their commands to the exec-server at `exec_server_url`. The lines
/// appended to make the logs consistent are stamped `now`, on the harness's clock.
///
/// # Errors
/// The rollout files can't be written or watched, or Codex can't start or resume a thread.
pub(super) async fn rebuild(
    codex: &Path,
    codex_home: &Path,
    exec_server_url: &str,
    model_provider_url: &str,
    threads: &[&[LogRow]],
    now: DateTime<Utc>,
) -> Result<(AppServer, Rollouts)> {
    let sessions = codex_home.join("sessions");
    let rollouts: Vec<LoggedRollout> = threads
        .iter()
        .map(|rows| LoggedRollout::from_log(rows, &sessions, now))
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
        append(&rollout.path, &rollout.appended)?;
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
    fn from_log(rows: &[LogRow], sessions: &Path, now: DateTime<Utc>) -> Self {
        let mut lines = Vec::new();
        let mut client_calls = HashMap::new();
        let mut process_calls = HashMap::new();
        let mut process_reads = HashMap::new();
        let mut processes: HashMap<String, ProcessOutput> = HashMap::new();
        let mut outputs = HashMap::new();
        for row in rows {
            match &row.entry {
                LogEntry::Log {
                    native: Some(line), ..
                } => lines.push(line.clone()),
                LogEntry::Request {
                    request:
                        Request::Workspace(WorkspaceRequest {
                            tool: WorkspaceTool::Operation(operation),
                            ..
                        }),
                    native,
                } => {
                    let request: CodexRequest = serde_json::from_value(operation.body.clone())
                        .expect("the relay's operations are Codex requests");
                    match request {
                        CodexRequest::ProcessStart(start) if !native.is_null() => {
                            process_calls.insert(start.process_id, tool_call_id(native));
                        }
                        CodexRequest::ProcessRead(ref read) => {
                            process_reads.insert(row.id, (read.process_id.clone(), request));
                        }
                        _ => {}
                    }
                }
                LogEntry::Request {
                    request: Request::Client(_),
                    native,
                } if !native.is_null() => {
                    client_calls.insert(row.id, tool_call_id(native));
                }
                LogEntry::Response {
                    response,
                    responds_to: Some(request),
                } => {
                    if let Some(call_id) = client_calls.get(request) {
                        outputs.insert(call_id.clone(), client_output(response));
                    }
                    if let (
                        Some((process_id, read)),
                        Response::Workspace {
                            result: WorkspaceResult::Operation(answer),
                            ..
                        },
                    ) = (process_reads.get(request), response)
                        && let Ok(CodexAnswer::Result(result)) = read.answer(answer.clone())
                        && let CodexResult::ProcessRead(read) = *result
                    {
                        processes
                            .entry(process_id.clone())
                            .or_default()
                            .add(read, row.id);
                    }
                }
                _ => {}
            }
        }
        for (process_id, call_id) in process_calls {
            if let Some(output) = processes
                .get(&process_id)
                .and_then(ProcessOutput::tool_output)
            {
                outputs.insert(call_id, output);
            }
        }

        let session_meta = lines
            .first()
            .expect("a logged rollout starts with its session_meta");
        let thread = session_meta["payload"]["id"]
            .as_str()
            .expect("a session_meta names its thread")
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
                (Some("response_item"), Some("function_call")) => {
                    calls.push(payload["call_id"].as_str().expect("a tool call has its ID"));
                }
                (Some("response_item"), Some("function_call_output")) => {
                    answered_calls.insert(
                        payload["call_id"]
                            .as_str()
                            .expect("an output names its call"),
                    );
                }
                _ => {}
            }
        }

        let mut ordinal = lines.last().expect("the log holds the session_meta")["ordinal"]
            .as_u64()
            .expect("a rollout line has its ordinal");
        let mut appended = Vec::new();
        for call_id in calls.into_iter().filter(|_| turn_is_open) {
            if answered_calls.contains(call_id) {
                continue;
            }
            if let Some(output) = outputs.remove(call_id) {
                ordinal += 1;
                appended.push(json!({
                    "timestamp": now.to_rfc3339_opts(SecondsFormat::Millis, true),
                    "ordinal": ordinal,
                    "type": "response_item",
                    "payload": {"type": "function_call_output", "call_id": call_id, "output": output},
                }));
            }
        }

        Self {
            model: model
                .expect("a thread's rollout has a turn context")
                .to_owned(),
            continues: turn_is_open,
            thread,
            path,
            lines,
            appended,
        }
    }
}

/// The call ID of a tool request whose `native` is its [`CodexToolCall`].
fn tool_call_id(native: &Value) -> String {
    let tool_call: CodexToolCall = serde_json::from_value(native.clone())
        .expect("a Codex tool request's native is its tool call");
    tool_call.call_id
}

/// The output Codex gives the model for a call to one of the thread's own tools, which
/// `response` answers.
fn client_output(response: &Response) -> String {
    match response {
        Response::Client(ToolResult::Output(text) | ToolResult::Error(text)) => text.clone(),
        other => panic!("a client tool call was answered with {other:?}"),
    }
}

/// What a process printed and how it exited, from the logged answers to the reads of it.
#[derive(Default)]
struct ProcessOutput {
    /// Each chunk's bytes, by its number in the process's sequence, so that reads returning
    /// the same chunk count it once.
    chunks: BTreeMap<u64, Vec<u8>>,
    /// The exit code, and the row of the first answer that held it.
    exit: Option<(i32, EventId)>,
}

impl ProcessOutput {
    /// Adds what `read`, answered in the row `row`, returned.
    fn add(&mut self, read: ProcessReadResult, row: EventId) {
        for chunk in read.chunks {
            self.chunks.insert(chunk.seq, chunk.chunk.0);
        }
        if let (None, Some(exit_code)) = (self.exit, read.exit_code) {
            self.exit = Some((exit_code, row));
        }
    }

    /// The output Codex gives the model once the process exited, formatted and truncated as
    /// Codex's `exec_command` does it, or `None` while it runs. Its chunk ID is the row that
    /// first held the exit, where Codex's are random, and its wall time is 0, as the log doesn't
    /// hold how long the process ran.
    fn tool_output(&self) -> Option<String> {
        let (exit_code, row) = self.exit?;
        let output =
            String::from_utf8_lossy(&self.chunks.values().flatten().copied().collect::<Vec<_>>())
                .into_owned();
        Some(format!(
            "Chunk ID: {:06x}\nWall time: 0.0000 seconds\nProcess exited with code {exit_code}\n\
             Original token count: {}\nOutput:\n{}",
            row.0 & 0xff_ffff,
            tokens(output.len()),
            truncated_like_codex(&output),
        ))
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
