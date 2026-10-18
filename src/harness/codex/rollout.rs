//! Codex's rollout files: one JSONL file per Codex thread under `CODEX_HOME/sessions/`, which is
//! everything `thread/resume` needs to rebuild the thread. HaaS logs each line as it lands,
//! verbatim, beside the harness-neutral [`Event`] it records, so the log alone rebuilds every
//! thread exactly. Lines are read from the files and not from the app-server's notifications,
//! which can arrive before their line is written. Start at [`Rollouts::watch`].
//!
//! Codex compresses rollout files into `.jsonl.zst` once they are a week old. Every file here is
//! written fresh when its thread is rebuilt, so none lives that long, and compressed files are
//! ignored.
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use chrono::DateTime;
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::harness::{ContentKind, Event, TurnOutcome};

/// Every rollout file under one `sessions` directory, watched for the lines Codex writes.
pub(super) struct Rollouts {
    /// Kept so the watch lasts as long as this does.
    _watcher: RecommendedWatcher,
    changes: mpsc::UnboundedReceiver<notify::Result<notify::Event>>,
    /// Files a change named that haven't been read since.
    changed: VecDeque<PathBuf>,
    files: HashMap<PathBuf, RolloutFile>,
}

/// The lines one Codex thread's rollout file gained, in order.
#[derive(Debug, PartialEq)]
pub(super) struct Written {
    pub(super) thread: CodexThread,
    pub(super) lines: Vec<RolloutLine>,
}

/// A Codex thread, as its rollout file's first line names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CodexThread {
    pub(super) id: String,
    /// The thread that spawned it, for a subagent.
    pub(super) parent: Option<String>,
}

/// One line of a rollout file, decoded.
#[derive(Debug, PartialEq)]
pub(super) struct RolloutLine {
    /// The line exactly as Codex wrote it.
    pub(super) line: Value,
    /// When Codex wrote it, in Unix milliseconds on the harness's clock.
    pub(super) harness_time: i64,
    pub(super) event: Option<Event>,
}

/// How far one rollout file has been read.
struct RolloutFile {
    /// Known once the first line is read.
    thread: Option<CodexThread>,
    read: u64,
    /// The start of a line Codex is still writing.
    partial: Vec<u8>,
    decoder: Decoder,
}

/// What decoding a line needs to know from the lines before it.
#[derive(Default)]
struct Decoder {
    /// The model of the latest turn context.
    model: Option<String>,
    /// Tool calls an item reported failed or declined, until their output arrives.
    failed_calls: HashSet<String>,
    /// Whether a turn started and hasn't ended. A thread rebuilt mid-turn goes on in a Codex turn
    /// of its own, which is the same turn to HaaS.
    turn_is_open: bool,
}

impl Rollouts {
    /// Watches `sessions`, which must exist. Files already there are read through first, as
    /// lines HaaS already logged, so only lines written from now on come out of [`Self::next`].
    ///
    /// # Errors
    /// The directory can't be watched, or a file in it can't be read or holds a line that isn't
    /// Codex's.
    pub(super) fn watch(sessions: &Path) -> Result<Self> {
        let (sender, changes) = mpsc::unbounded_channel();
        let mut watcher = notify::recommended_watcher(move |change| {
            // Fails only once the watch is dropped, and then nobody waits for the change.
            let _ = sender.send(change);
        })?;
        // Watched before the files are read, so a line written in between is not missed.
        watcher
            .watch(sessions, RecursiveMode::Recursive)
            .with_context(|| format!("watch {}", sessions.display()))?;
        let mut rollouts = Self {
            _watcher: watcher,
            changes,
            changed: VecDeque::new(),
            files: HashMap::new(),
        };
        for path in rollout_paths(sessions)? {
            rollouts.read(&path)?;
        }

        Ok(rollouts)
    }

    /// The next lines Codex wrote to one file. Cancel safe.
    ///
    /// # Errors
    /// The watch fails, or a file can't be read or holds a line that isn't Codex's.
    pub(super) async fn next(&mut self) -> Result<Written> {
        loop {
            while let Some(path) = self.changed.pop_front() {
                if let Some(written) = self.read(&path)? {
                    return Ok(written);
                }
            }
            let Some(change) = self.changes.recv().await else {
                bail!("the rollout watch stopped");
            };
            for path in change.context("watch the rollout files")?.paths {
                // Codex makes a directory per day, and a file can land in a new one before the
                // directory is watched, so a new directory is read through.
                if path.is_dir() {
                    self.changed.extend(rollout_paths(&path)?);
                } else if is_rollout(&path) {
                    self.changed.push_back(path);
                }
            }
        }
    }

    /// Reads what `path` gained since it was last read: `None` when no whole line did.
    fn read(&mut self, path: &Path) -> Result<Option<Written>> {
        let file = self
            .files
            .entry(path.to_owned())
            .or_insert_with(|| RolloutFile {
                thread: None,
                read: 0,
                partial: Vec::new(),
                decoder: Decoder::default(),
            });
        let mut opened = File::open(path).with_context(|| format!("open {}", path.display()))?;
        opened.seek(SeekFrom::Start(file.read))?;
        let mut gained = Vec::new();
        opened.read_to_end(&mut gained)?;
        file.read += gained.len() as u64;
        file.partial.extend(gained);

        let mut lines = Vec::new();
        while let Some(end) = file.partial.iter().position(|byte| *byte == b'\n') {
            let text: Vec<u8> = file.partial.drain(..=end).collect();
            let line: Value = serde_json::from_slice(&text)
                .with_context(|| format!("parse a line of {}", path.display()))?;
            if file.thread.is_none() {
                file.thread = Some(CodexThread::from_session_meta(&line)?);
            }
            lines.push(file.decoder.decode(line)?);
        }
        let Some(thread) = file.thread.clone() else {
            return Ok(None);
        };

        Ok((!lines.is_empty()).then_some(Written { thread, lines }))
    }
}

/// Every rollout file under `directory`, at any depth.
fn rollout_paths(directory: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_dir() {
            paths.extend(rollout_paths(&path)?);
        } else if is_rollout(&path) {
            paths.push(path);
        }
    }

    Ok(paths)
}

/// Codex names an uncompressed rollout file `rollout-<time>-<thread>.jsonl`.
fn is_rollout(path: &Path) -> bool {
    path.extension()
        .is_some_and(|extension| extension == "jsonl")
}

impl CodexThread {
    /// The thread a rollout file's first line, its `session_meta`, names.
    ///
    /// # Errors
    /// The line isn't a `session_meta` with the thread's ID.
    fn from_session_meta(line: &Value) -> Result<Self> {
        let payload = &line["payload"];
        let (Some("session_meta"), Some(id)) = (line["type"].as_str(), payload["id"].as_str())
        else {
            bail!("a rollout file starts with {line}, not its session_meta");
        };

        Ok(Self {
            id: id.to_owned(),
            parent: payload["parent_thread_id"].as_str().map(str::to_owned),
        })
    }
}

impl Decoder {
    /// Decodes one line.
    ///
    /// # Errors
    /// The line has no timestamp, or records a model call before any turn context named the
    /// model.
    fn decode(&mut self, line: Value) -> Result<RolloutLine> {
        let Some(timestamp) = line["timestamp"].as_str() else {
            bail!("a rollout line has no timestamp: {line}");
        };
        let harness_time = DateTime::parse_from_rfc3339(timestamp)
            .with_context(|| format!("parse the rollout timestamp {timestamp:?}"))?
            .timestamp_millis();
        let payload = &line["payload"];
        let event = match line["type"].as_str() {
            Some("turn_context") => {
                self.model = payload["model"].as_str().map(str::to_owned);
                None
            }
            Some("token_usage_record") => {
                let (Some(response_id), Some(model)) =
                    (payload["response_id"].as_str(), self.model.clone())
                else {
                    bail!("a model call's usage came without a response ID or a model: {line}");
                };
                Some(Event::ModelCalled {
                    response_id: response_id.to_owned(),
                    model,
                    usage: payload["usage"].clone(),
                })
            }
            Some("event_msg") => self.event_msg(payload),
            Some("response_item") => self.response_item(payload),
            _ => None,
        };

        Ok(RolloutLine {
            line,
            harness_time,
            event,
        })
    }

    /// The event a Codex event marks: a turn's start or end. An item that failed is remembered
    /// for its tool call's output.
    fn event_msg(&mut self, payload: &Value) -> Option<Event> {
        let error = payload["error"]["message"].as_str().map(str::to_owned);
        let kind = payload["type"].as_str()?;
        let turn_was_open = self.turn_is_open;
        match kind {
            "task_started" => self.turn_is_open = true,
            "task_complete" | "turn_aborted" => self.turn_is_open = false,
            _ => {}
        }
        match kind {
            "task_started" => (!turn_was_open).then_some(Event::TurnStarted),
            "task_complete" => Some(Event::TurnFinished {
                outcome: match error {
                    Some(message) => TurnOutcome::Failed { message },
                    None => TurnOutcome::Completed,
                },
            }),
            "turn_aborted" => Some(Event::TurnFinished {
                outcome: TurnOutcome::Interrupted {
                    reason: error.or_else(|| payload["reason"].as_str().map(str::to_owned)),
                },
            }),
            "item_completed" => {
                let item = &payload["item"];
                if let (Some(id), Some("failed" | "declined")) =
                    (item["id"].as_str(), item["status"].as_str())
                {
                    self.failed_calls.insert(id.to_owned());
                }
                None
            }
            _ => None,
        }
    }

    /// The event an item of the model's history records: what the model wrote, a tool call, or
    /// a tool call's output as the model sees it. Messages from the user or the system are
    /// already in the log as HaaS wrote them, so they record none. A Codex item is one part, so
    /// its parts' text is joined.
    fn response_item(&mut self, item: &Value) -> Option<Event> {
        let id = || item["id"].as_str().unwrap_or_default().to_owned();
        let call_id = || item["call_id"].as_str().unwrap_or_default().to_owned();
        match item["type"].as_str()? {
            "message" if item["role"] == "assistant" => Some(Event::Content {
                message_id: id(),
                part_id: "0".to_owned(),
                kind: ContentKind::Text,
                text: joined_text(&item["content"]),
            }),
            "reasoning" => Some(Event::Content {
                message_id: id(),
                part_id: "0".to_owned(),
                kind: ContentKind::Reasoning,
                text: joined_text(&item["summary"]),
            }),
            "function_call" => {
                let arguments = item["arguments"].as_str().unwrap_or_default();
                Some(Event::ToolStarted {
                    call_id: call_id(),
                    tool: item["name"].as_str().unwrap_or_default().to_owned(),
                    arguments: serde_json::from_str(arguments)
                        .unwrap_or_else(|_| Value::String(arguments.to_owned())),
                })
            }
            "custom_tool_call" => Some(Event::ToolStarted {
                call_id: call_id(),
                tool: item["name"].as_str().unwrap_or_default().to_owned(),
                arguments: item["input"].clone(),
            }),
            "function_call_output" | "custom_tool_call_output" => {
                let call_id = call_id();
                let output = match &item["output"] {
                    Value::String(text) => text.clone(),
                    items => joined_text(items),
                };
                Some(Event::ToolFinished {
                    is_error: self.failed_calls.remove(&call_id),
                    call_id,
                    output,
                })
            }
            _ => None,
        }
    }
}

/// The text of a list of content items, such as a message's content or a reasoning summary,
/// joined by blank lines. Items without text, such as images, are left out.
fn joined_text(items: &Value) -> String {
    items
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n\n")
}
