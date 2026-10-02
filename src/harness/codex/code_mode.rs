//! Codex's code mode (`exec` and `wait`) as HaaS runs it: each `exec` call starts a cell, a
//! script in a deterministic [`engine`] whose every input is logged in order, so any harness
//! manager rebuilds a running cell by replaying them; a replay that diverges from the log panics.
//! Nested calls are planned by the caller with `tools`; outputs follow Codex's
//! `handle_runtime_response`. Start at [`Cells`].
//!
//! # Deviations
//! Native Codex runs every script in one `codex-code-mode-host` process shared by all of its
//! threads, with no heap limit, so a runtime failure takes down that host and every cell on it.
//! HaaS runs each cell's isolate on its own thread inside the harness manager process:
//! - Out of heap: native V8 aborts the host, losing every cell on it. HaaS stops the cell at
//!   1 GiB and ends only that cell with Codex's "exec runtime ended unexpectedly"; the other
//!   cells and the session carry on.
//! - Fatal V8 error: native V8 aborts the host, losing every cell on it. In HaaS it aborts the
//!   manager process, and every thread that manager drives reopens from its log. V8 aborts the
//!   process once its fatal-error or OOM handler returns, so the dying manager can't end the
//!   cell. Instead a cell's launch and steps are committed before they run and marked when they
//!   finish (see [`Cells::run`]): a run whose finish never reached the log is retried once, then
//!   the cell ends with Codex's "exec runtime ended unexpectedly", so a step that always crashes
//!   V8 takes down at most two managers. A finish lost for any other reason, such as a manager
//!   dying for another thread or a stale commit, uses up the retry the same way.
//! - Script thread dying: native ends that cell with "exec runtime ended unexpectedly", and its
//!   failure handler then shuts down the host and every cell on it. In HaaS the thread runs only
//!   HaaS code, so its death is a bug: the harness panics, the thread reopens from its log and
//!   its cells replay, and the model sees nothing.
//! - Host process dying: native fails the calls in flight with the host's exit and loses every
//!   cell and stored value; the next `exec` starts a new host, and a `wait` for an old cell is
//!   told it belongs to a stale host generation. HaaS has no separate host; when the manager
//!   process dies, each thread reopens from its log and replays its cells, so nothing is lost
//!   and the model sees nothing.
//!
//! # Properties
//! - A session rebuilt from its log after any operation behaves exactly as the session that wrote
//!   the log would have from then on.
//!   ([`src/harness/codex/code_mode/tests.rs::a_session_rebuilt_from_its_log_at_any_point_carries_on_identically`](https://github.com/jgulian/haas/blob/main/src/harness/codex/code_mode/tests.rs))

mod engine;
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    io,
};

use codex_code_mode_protocol::{
    CodeModeToolKind, DEFAULT_EXEC_YIELD_TIME_MS, DEFAULT_WAIT_YIELD_TIME_MS,
    FunctionCallOutputContentItem as Item, ImageDetail, grpc, normalize_code_mode_identifier,
    parse_exec_source,
};
use codex_protocol::models::{
    DEFAULT_IMAGE_DETAIL, FunctionCallOutputContentItem as ModelItem, ImageDetail as ModelDetail,
    ImageReference,
};
use codex_utils_output_truncation::{
    TruncationPolicy, formatted_truncate_text_content_items_with_policy,
    truncate_function_output_items_with_policy,
};
use codex_utils_string::approx_tokens_from_byte_count;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use self::engine::{Effect, Engine, Input, Launch, Outcome, RUNTIME_ENDED};
use super::native::Native;
use crate::{
    harness::{contract::LogEntry, event::Event},
    timing::CODE_MODE_STEP_BUDGET,
};

/// Codex's default `max_output_tokens` for an observation (`unified_exec::resolve_max_tokens`).
const DEFAULT_MAX_OUTPUT_TOKENS: usize = 10_000;

/// A tool scripts call through `tools`, exactly as Codex's `Execute` request names it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct NestedTool {
    /// Codex's code-mode name, such as `clock__curr_time`.
    pub(super) name: String,
    /// The tool's own name, such as `curr_time`.
    pub(super) tool: String,
    pub(super) namespace: Option<String>,
    /// The `tools` property, from [`codex_code_mode_protocol::normalize_code_mode_identifier`].
    pub(super) global_name: String,
    /// What `ALL_TOOLS` shows.
    pub(super) description: String,
    pub(super) kind: CodeModeToolKind,
}

/// What the log says about cells, in a log row's `native`. A cell's `Start` and `Step`s are its
/// inputs, each run in the batch after the one that logs it; `Launched`, `Stepped` and `Retry`
/// say how those runs went; the rest record what the harness did with their effects.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case")]
pub(super) enum Record {
    /// An `exec` call started cell `cell` at `at`, with the script `code` and the session's
    /// stored values as earlier cells' `Finished` records left them.
    Start {
        cell: u64,
        call_id: String,
        code: String,
        yield_time_ms: u64,
        max_output_tokens: Option<usize>,
        tools: Vec<NestedTool>,
        seed: u64,
        at: u64,
    },
    /// The cell's launch ran to its first wait, in the isolate's local time zone, which a
    /// replay must share.
    Launched { cell: u64, time_zone: String },
    /// An input for the cell at `at`.
    Step { cell: u64, at: u64, input: Input },
    /// The cell's oldest step that had not run finished running.
    Stepped { cell: u64 },
    /// The cell's oldest launch or step that had not finished runs again: it ran once and never
    /// finished, so it may have crashed the manager running it.
    Retry { cell: u64 },
    /// A nested call was requested; `context` formats its answer. Precedes the request.
    Request {
        cell: u64,
        id: String,
        tool: String,
        input: Option<Value>,
        context: Value,
    },
    /// A `wait` call observes the cell from `at`.
    Wait {
        cell: u64,
        call_id: String,
        yield_time_ms: u64,
        max_tokens: Option<usize>,
        at: u64,
    },
    /// The output of an `exec` or `wait` call, after which `shown` of the cell's items have
    /// been shown.
    Observed {
        cell: u64,
        call_id: String,
        shown: usize,
        output: Value,
    },
    /// `notify` added an `exec` output to the turn.
    Notified { item: Value },
    /// The cell ended. `unshown` are the items no observation has shown yet; `writes` join the
    /// session's stored values unless the cell was terminated.
    Finished {
        cell: u64,
        error: Option<String>,
        terminated: bool,
        writes: BTreeMap<String, Value>,
        unshown: Vec<Item>,
    },
}

/// What the caller must act on after a cell moved.
#[derive(Debug, PartialEq)]
pub(super) enum Happened {
    /// A nested call to request, or to hold until a turn runs.
    Call { cell: u64, id: String },
    /// The output of an `exec` or `wait` call, already logged.
    Output { call_id: String, output: Value },
    /// An item for the history before the next model request, already logged.
    Notify(Value),
}

/// The session's cells and stored values. A cell lives across turns and interrupts, as Codex's
/// does, until its script ends, `wait` terminates it, or a step overruns its budget or memory.
#[derive(Default)]
pub(super) struct Cells {
    cells: BTreeMap<u64, Cell>,
    next: u64,
    stored: BTreeMap<String, Value>,
    /// The nested tools of the last cell, which a new cell reuses.
    tools: Option<Vec<NestedTool>>,
    /// How many batches [`Cells::run`] has started; what a batch logs runs in a later one.
    batch: u64,
}

struct Cell {
    call_id: String,
    tools: Vec<NestedTool>,
    engine: Option<Engine>,
    /// Items produced and not shown yet.
    unshown: Vec<Item>,
    /// How many items observations have shown.
    shown: usize,
    /// Nested calls without a result, in the order the script made them.
    calls: Vec<Pending>,
    /// Timers set and not fired or cleared, with their due times.
    timers: BTreeMap<u64, u64>,
    observer: Option<Observer>,
    end: Option<End>,
    /// What the log holds of a cell not replayed yet.
    journal: Option<Journal>,
    /// The launch or steps logged and not run yet, in log order, with the batch that logged each.
    queued: VecDeque<(Queued, u64)>,
    /// Set on a reopened cell whose oldest queued run already started and never finished.
    unfinished: Option<Unfinished>,
}

enum Queued {
    Launch(Launch),
    Step(Input, u64),
}

/// How often a reopened cell's oldest queued run started without finishing.
#[derive(Clone, Copy)]
enum Unfinished {
    Once,
    Twice,
}

struct Pending {
    id: String,
    tool: usize,
    input: Option<Value>,
    /// Set once the call is requested.
    context: Option<Value>,
}

struct Observer {
    call_id: String,
    started: u64,
    deadline: u64,
    max_tokens: Option<usize>,
}

enum End {
    Completed(Option<String>),
    Terminated,
}

enum Status {
    Yielded,
    Ended,
}

struct Journal {
    launch: Launch,
    /// Set once the launch ran.
    time_zone: Option<String>,
    steps: Vec<(Input, u64)>,
    /// How many of `steps` ran.
    ran: usize,
    /// Whether the oldest run that has not finished was already retried.
    retried: bool,
    requests: Vec<(String, String, Option<Value>, Value)>,
}

#[derive(Deserialize)]
struct WaitArgs {
    cell_id: String,
    #[serde(default = "default_wait_yield_time_ms")]
    yield_time_ms: u64,
    #[serde(default)]
    max_tokens: Option<usize>,
    #[serde(default)]
    terminate: bool,
}

fn default_wait_yield_time_ms() -> u64 {
    DEFAULT_WAIT_YIELD_TIME_MS
}

impl NestedTool {
    /// A tool as Codex's `Execute` request names it, unless its kind is one this protocol
    /// version does not define.
    pub(super) fn from_definition(definition: grpc::ToolDefinition) -> Option<Self> {
        let kind = match grpc::ToolKind::try_from(definition.kind).ok()? {
            grpc::ToolKind::Function => CodeModeToolKind::Function,
            grpc::ToolKind::Freeform => CodeModeToolKind::Freeform,
            grpc::ToolKind::Unspecified => return None,
        };
        let tool_name = definition.tool_name.unwrap_or_default();
        Some(Self {
            global_name: normalize_code_mode_identifier(&definition.name),
            name: definition.name,
            tool: tool_name.name,
            namespace: tool_name.namespace,
            description: definition.description,
            kind,
        })
    }
}

impl Cells {
    pub(super) fn tools(&self) -> Option<&[NestedTool]> {
        self.tools.as_deref()
    }

    pub(super) fn set_tools(&mut self, tools: Vec<NestedTool>) {
        self.tools = Some(tools);
    }

    /// Apply a record read back from the log. Cells still running are rebuilt by [`Cells::replay`].
    pub(super) fn read(&mut self, record: Record) {
        match record {
            Record::Start {
                cell,
                call_id,
                code,
                yield_time_ms,
                max_output_tokens,
                tools,
                seed,
                at,
            } => {
                self.next = self.next.max(cell + 1);
                self.tools = Some(tools.clone());
                let launch = Launch {
                    code,
                    tools: tools.clone(),
                    stored: self.stored.clone(),
                    seed,
                    at,
                };
                let mut new = Cell::new(call_id.clone(), tools);
                new.observer = Some(Observer::new(call_id, at, yield_time_ms, max_output_tokens));
                new.journal = Some(Journal {
                    launch,
                    time_zone: None,
                    steps: Vec::new(),
                    ran: 0,
                    retried: false,
                    requests: Vec::new(),
                });
                self.cells.insert(cell, new);
            }
            Record::Launched { cell, time_zone } => {
                if let Some(journal) = self.journal(cell) {
                    journal.time_zone = Some(time_zone);
                    journal.retried = false;
                }
            }
            Record::Step { cell, at, input } => {
                if let Some(journal) = self.journal(cell) {
                    journal.steps.push((input, at));
                }
            }
            Record::Stepped { cell } => {
                if let Some(journal) = self.journal(cell) {
                    journal.ran += 1;
                    journal.retried = false;
                }
            }
            Record::Retry { cell } => {
                if let Some(journal) = self.journal(cell) {
                    journal.retried = true;
                }
            }
            Record::Request {
                cell,
                id,
                tool,
                input,
                context,
            } => {
                if let Some(journal) = self.journal(cell) {
                    journal.requests.push((id, tool, input, context));
                }
            }
            Record::Wait {
                cell,
                call_id,
                yield_time_ms,
                max_tokens,
                at,
            } => {
                if let Some(cell) = self.cells.get_mut(&cell) {
                    cell.observer = Some(Observer::new(call_id, at, yield_time_ms, max_tokens));
                }
            }
            Record::Observed {
                cell,
                call_id,
                shown,
                ..
            } => {
                let Some(entry) = self.cells.get_mut(&cell) else {
                    return;
                };
                entry.shown = shown;
                if entry
                    .observer
                    .as_ref()
                    .is_some_and(|observer| observer.call_id == call_id)
                {
                    entry.observer = None;
                }
                if entry.end.is_some() {
                    self.cells.remove(&cell);
                }
            }
            Record::Notified { .. } => {}
            Record::Finished {
                cell,
                error,
                terminated,
                writes,
                unshown,
            } => {
                if !terminated {
                    self.stored.extend(writes);
                }
                if let Some(entry) = self.cells.get_mut(&cell) {
                    entry.end = Some(if terminated {
                        End::Terminated
                    } else {
                        End::Completed(error)
                    });
                    entry.unshown = unshown;
                    entry.journal = None;
                    entry.calls.clear();
                    entry.timers.clear();
                }
            }
        }
    }

    fn journal(&mut self, cell: u64) -> Option<&mut Journal> {
        self.cells.get_mut(&cell)?.journal.as_mut()
    }

    /// Rebuild every running cell read from the log by replaying its inputs, keeping only the
    /// observers of `open_calls`, the calls still waiting for output.
    ///
    /// # Assumptions
    /// Replay never diverges: a cell given its logged launch and inputs, on the same V8 build and
    /// in the same time zone, makes exactly the calls, timers and end the log records. A
    /// divergence means HaaS's core guarantee failed, so it panics instead of returning an error.
    ///
    /// # Errors
    /// Fails when a cell's runtime cannot start.
    pub(super) async fn replay(&mut self, open_calls: &HashSet<String>) -> Result<(), ()> {
        for (id, cell) in &mut self.cells {
            if cell
                .observer
                .as_ref()
                .is_some_and(|observer| !open_calls.contains(&observer.call_id))
            {
                cell.observer = None;
            }
            let Some(journal) = cell.journal.take() else {
                continue;
            };
            cell.replay(*id, journal).await?;
        }
        Ok(())
    }

    /// Start a cell for the `exec` call `call_id`: the custom call's `input`, or a function call
    /// when `custom` is false. Its launch runs in the next batch.
    ///
    /// # Assumptions
    /// The session's nested tools are set.
    ///
    /// # Errors
    /// Refuses input Codex would refuse, with the call's output, logging nothing.
    pub(super) fn start(
        &mut self,
        call_id: &str,
        input: &str,
        custom: bool,
        at: u64,
        out: &mut Vec<LogEntry>,
    ) -> Result<(), String> {
        if !custom {
            return Err("exec expects raw JavaScript source text".to_owned());
        }
        let source = parse_exec_source(input)?;
        let tools = self
            .tools
            .clone()
            .expect("the session's nested tools are listed before an exec starts");
        let id = self.next.max(1);
        let seed = uuid::Uuid::new_v4().as_u128() as u64;
        let yield_time_ms = source.yield_time_ms.unwrap_or(DEFAULT_EXEC_YIELD_TIME_MS);
        let launch = Launch {
            code: source.code.clone(),
            tools: tools.clone(),
            stored: self.stored.clone(),
            seed,
            at,
        };
        self.next = id + 1;
        out.push(cell_log(
            Record::Start {
                cell: id,
                call_id: call_id.to_owned(),
                code: source.code,
                yield_time_ms,
                max_output_tokens: source.max_output_tokens,
                tools: tools.clone(),
                seed,
                at,
            },
            None,
        ));
        let mut cell = Cell::new(call_id.to_owned(), tools);
        cell.observer = Some(Observer::new(
            call_id.to_owned(),
            at,
            yield_time_ms,
            source.max_output_tokens,
        ));
        cell.queued.push_back((Queued::Launch(launch), self.batch));
        self.cells.insert(id, cell);
        Ok(())
    }

    /// Answer the `wait` call `call_id` with JSON `arguments`.
    ///
    /// # Errors
    /// Returns the call's output as Codex answers a `wait` it cannot run.
    pub(super) fn wait(
        &mut self,
        call_id: &str,
        arguments: &str,
        at: u64,
        out: &mut Vec<LogEntry>,
    ) -> Result<Vec<Happened>, String> {
        let args: WaitArgs = serde_json::from_str(arguments)
            .map_err(|error| format!("failed to parse function arguments: {error}"))?;
        let found = args
            .cell_id
            .parse::<u64>()
            .ok()
            .filter(|id| self.cells.contains_key(id));
        let Some(id) = found else {
            let output = observation(
                "Script failed",
                Vec::new(),
                Some(&format!("exec cell {} not found", args.cell_id)),
                args.max_tokens,
                0,
            );
            out.push(cell_log(
                Record::Observed {
                    cell: 0,
                    call_id: call_id.to_owned(),
                    shown: 0,
                    output: output.clone(),
                },
                Some(Event::ToolFinished {
                    call_id: call_id.to_owned(),
                    output: output_text(&output),
                    is_error: false,
                }),
            ));
            return Ok(vec![Happened::Output {
                call_id: call_id.to_owned(),
                output,
            }]);
        };
        let cell = self.cells.get_mut(&id).expect("the cell was found");
        if cell.observer.is_some() {
            return Err(format!("exec cell {id} already has an active observer"));
        }
        out.push(cell_log(
            Record::Wait {
                cell: id,
                call_id: call_id.to_owned(),
                yield_time_ms: args.yield_time_ms,
                max_tokens: args.max_tokens,
                at,
            },
            None,
        ));
        cell.observer = Some(Observer::new(
            call_id.to_owned(),
            at,
            args.yield_time_ms,
            args.max_tokens,
        ));
        if args.terminate && cell.end.is_none() {
            cell.end(id, End::Terminated, BTreeMap::new(), out);
        }
        if cell.end.is_some() {
            return Ok(vec![self.observe(id, Status::Ended, at, out)]);
        }
        Ok(Vec::new())
    }

    /// Give cell `cell` the result of its nested call `id` at `at`, to run in the next batch. A
    /// result for a call the cell no longer waits for is dropped.
    pub(super) fn deliver(
        &mut self,
        cell: u64,
        id: &str,
        result: Result<String, String>,
        at: u64,
        out: &mut Vec<LogEntry>,
    ) {
        let batch = self.batch;
        let Some(entry) = self.cells.get_mut(&cell) else {
            return;
        };
        let Some(index) = entry.calls.iter().position(|call| call.id == id) else {
            return;
        };
        entry.calls.remove(index);
        let input = Input::Tool {
            id: id.to_owned(),
            result,
        };
        entry.queue(cell, input, at, batch, out);
    }

    /// Queue due timers to run in the next batch and yield observers whose deadline passed, in
    /// time order, as of `now`.
    pub(super) fn tick(&mut self, now: u64, out: &mut Vec<LogEntry>) -> Vec<Happened> {
        let batch = self.batch;
        let mut happened = Vec::new();
        while let Some((due, cell, timer)) = self.next_event()
            && due <= now
        {
            match timer {
                Some(timer) => {
                    let entry = self.cells.get_mut(&cell).expect("the timer's cell exists");
                    entry.timers.remove(&timer);
                    entry.queue(cell, Input::Timer { id: timer }, now, batch, out);
                }
                None => happened.push(self.observe(cell, Status::Yielded, now, out)),
            }
        }
        happened
    }

    /// Run the launches and steps earlier batches logged, in log order. A reopened cell whose
    /// oldest queued run started and never finished first logs [`Record::Retry`], and runs it
    /// in the next batch; if that run never finishes either, the cell ends as Codex ends a dead
    /// runtime.
    ///
    /// # Assumptions
    /// Each call starts one `advance`, before anything else there touches the cells, and the
    /// manager calls `advance` again only after committing what the previous one logged.
    ///
    /// # Errors
    /// Fails when the host cannot start a cell's thread. The session must then be dropped; the
    /// next claim reopens it and retries the launch.
    pub(super) async fn run(
        &mut self,
        now: u64,
        in_turn: bool,
        out: &mut Vec<LogEntry>,
    ) -> Result<Vec<Happened>, io::Error> {
        self.batch += 1;
        let mut happened = Vec::new();
        let ids: Vec<u64> = self.cells.keys().copied().collect();
        for id in ids {
            happened.extend(self.run_cell(id, now, in_turn, out).await?);
        }
        Ok(happened)
    }

    async fn run_cell(
        &mut self,
        id: u64,
        now: u64,
        in_turn: bool,
        out: &mut Vec<LogEntry>,
    ) -> Result<Vec<Happened>, io::Error> {
        let batch = self.batch;
        let cell = self.cells.get_mut(&id).expect("the cell exists");
        match cell.unfinished.take() {
            Some(Unfinished::Twice) => {
                let ended = End::Completed(Some(RUNTIME_ENDED.to_owned()));
                cell.end(id, ended, BTreeMap::new(), out);
                if cell.observer.is_some() {
                    return Ok(vec![self.observe(id, Status::Ended, now, out)]);
                }
                return Ok(Vec::new());
            }
            Some(Unfinished::Once) => {
                out.push(cell_log(Record::Retry { cell: id }, None));
                for (_, logged) in &mut cell.queued {
                    *logged = batch;
                }
                return Ok(Vec::new());
            }
            None => {}
        }
        let mut happened = Vec::new();
        while let Some(cell) = self.cells.get_mut(&id)
            && cell
                .queued
                .front()
                .is_some_and(|(_, logged)| *logged < batch)
        {
            let (queued, _) = cell.queued.pop_front().expect("the front was just checked");
            let outcome = match queued {
                Queued::Launch(launch) => {
                    let (engine, time_zone, outcome) =
                        Engine::start(launch, Some(CODE_MODE_STEP_BUDGET)).await?;
                    out.push(cell_log(
                        Record::Launched {
                            cell: id,
                            time_zone,
                        },
                        None,
                    ));
                    cell.engine = Some(engine);
                    outcome
                }
                Queued::Step(input, at) => {
                    let engine = cell
                        .engine
                        .as_mut()
                        .expect("a cell's steps run after its launch");
                    let outcome = engine.step(input, at, Some(CODE_MODE_STEP_BUDGET)).await;
                    out.push(cell_log(Record::Stepped { cell: id }, None));
                    outcome
                }
            };
            happened.extend(self.absorb(id, outcome, now, in_turn, out));
        }
        Ok(happened)
    }

    /// The earliest timer or observer deadline: its time, cell, and timer ID for a timer. An
    /// observer waits while its cell has a run queued, so input that arrived before a tick
    /// reaches the script before the observer yields, as it did when inputs ran on arrival.
    fn next_event(&self) -> Option<(u64, u64, Option<u64>)> {
        let mut next: Option<(u64, u64, Option<u64>)> = None;
        for (id, cell) in &self.cells {
            if cell.engine.is_some() {
                for (timer, due) in &cell.timers {
                    if next.is_none_or(|(time, ..)| *due < time) {
                        next = Some((*due, *id, Some(*timer)));
                    }
                }
            }
            if let Some(observer) = &cell.observer
                && cell.end.is_none()
                && cell.queued.is_empty()
                && cell.unfinished.is_none()
                && next.is_none_or(|(time, ..)| observer.deadline < time)
            {
                next = Some((observer.deadline, *id, None));
            }
        }
        next
    }

    /// When the session next needs to run for its cells, in Unix milliseconds: at once while a
    /// run is queued.
    pub(super) fn wake_at(&self) -> Option<u64> {
        let queued = self
            .cells
            .values()
            .any(|cell| !cell.queued.is_empty() || cell.unfinished.is_some());
        if queued {
            return Some(0);
        }
        self.next_event().map(|(time, ..)| time)
    }

    /// An interrupt aborted every open call; the cells keep running unobserved.
    pub(super) fn drop_observers(&mut self) {
        for cell in self.cells.values_mut() {
            cell.observer = None;
        }
    }

    /// The tool and input of the nested call `id` of `cell`.
    pub(super) fn call(&self, cell: u64, id: &str) -> Option<(&NestedTool, Option<&Value>)> {
        let cell = self.cells.get(&cell)?;
        let call = cell.calls.iter().find(|call| call.id == id)?;
        Some((cell.tools.get(call.tool)?, call.input.as_ref()))
    }

    /// The tool and formatting context of the requested nested call `id` of `cell`.
    pub(super) fn requested(&self, cell: u64, id: &str) -> Option<(&NestedTool, &Value)> {
        let cell = self.cells.get(&cell)?;
        let call = cell.calls.iter().find(|call| call.id == id)?;
        Some((cell.tools.get(call.tool)?, call.context.as_ref()?))
    }

    /// Log that the nested call `id` of `cell` is requested, with what formats its answer.
    pub(super) fn request(&mut self, cell: u64, id: &str, context: Value, out: &mut Vec<LogEntry>) {
        let Some(entry) = self.cells.get_mut(&cell) else {
            return;
        };
        let Some(call) = entry.calls.iter_mut().find(|call| call.id == id) else {
            return;
        };
        let tool = entry
            .tools
            .get(call.tool)
            .map(|tool| tool.name.clone())
            .unwrap_or_default();
        out.push(cell_log(
            Record::Request {
                cell,
                id: id.to_owned(),
                tool,
                input: call.input.clone(),
                context: context.clone(),
            },
            None,
        ));
        call.context = Some(context);
    }

    /// Nested calls made outside a turn and not requested yet, in order.
    pub(super) fn held(&self) -> Vec<(u64, String)> {
        self.cells
            .iter()
            .filter(|(_, cell)| cell.engine.is_some())
            .flat_map(|(id, cell)| {
                cell.calls
                    .iter()
                    .filter(|call| call.context.is_none())
                    .map(|call| (*id, call.id.clone()))
            })
            .collect()
    }

    /// Apply a live step's outcome to cell `id`.
    fn absorb(
        &mut self,
        id: u64,
        outcome: Outcome,
        at: u64,
        in_turn: bool,
        out: &mut Vec<LogEntry>,
    ) -> Vec<Happened> {
        let mut happened = Vec::new();
        let Outcome { effects, killed } = outcome;
        if let Some(kill) = killed {
            if let Some(cell) = self.cells.get_mut(&id) {
                // Only the items survive a stopped step; its calls are never requested.
                for effect in effects {
                    if let Effect::Item(item) = effect {
                        cell.unshown.push(item);
                    }
                }
                cell.end(
                    id,
                    End::Completed(Some(kill.message())),
                    BTreeMap::new(),
                    out,
                );
            }
        } else {
            happened = self.apply_effects(id, effects, at, in_turn, out);
        }
        if self
            .cells
            .get(&id)
            .is_some_and(|cell| cell.end.is_some() && cell.observer.is_some())
        {
            happened.push(self.observe(id, Status::Ended, at, out));
        }
        happened
    }

    fn apply_effects(
        &mut self,
        id: u64,
        effects: Vec<Effect>,
        at: u64,
        in_turn: bool,
        out: &mut Vec<LogEntry>,
    ) -> Vec<Happened> {
        let mut happened = Vec::new();
        for effect in effects {
            if let Effect::Finished { writes, .. } = &effect {
                self.stored.extend(writes.clone());
            }
            let Some(cell) = self.cells.get_mut(&id) else {
                return happened;
            };
            match effect {
                Effect::Item(item) => cell.unshown.push(item),
                Effect::Call {
                    id: call,
                    tool,
                    input,
                } => {
                    cell.calls.push(Pending {
                        id: call.clone(),
                        tool,
                        input,
                        context: None,
                    });
                    happened.push(Happened::Call { cell: id, id: call });
                }
                Effect::Notify(text) if in_turn => {
                    let item = json!({
                        "type": "custom_tool_call_output", "call_id": cell.call_id,
                        "name": "exec", "output": text,
                    });
                    out.push(cell_log(Record::Notified { item: item.clone() }, None));
                    happened.push(Happened::Notify(item));
                }
                Effect::Notify(_) => {}
                Effect::Timer { id: timer, due } => {
                    cell.timers.insert(timer, due);
                }
                Effect::ClearTimer(timer) => {
                    cell.timers.remove(&timer);
                }
                Effect::Yield => {
                    if cell.observer.is_some() {
                        happened.push(self.observe(id, Status::Yielded, at, out));
                    }
                }
                Effect::Finished { error, writes } => {
                    cell.end(id, End::Completed(error), writes, out);
                }
            }
        }
        happened
    }

    /// Answer cell `id`'s observer with the items not shown yet. An ended cell closes.
    fn observe(&mut self, id: u64, status: Status, at: u64, out: &mut Vec<LogEntry>) -> Happened {
        let cell = self
            .cells
            .get_mut(&id)
            .expect("only live cells are observed");
        let observer = cell.observer.take().expect("only observed cells yield");
        let items = std::mem::take(&mut cell.unshown);
        cell.shown += items.len();
        let (status, error) = match (status, &cell.end) {
            (Status::Yielded, _) => (format!("Script running with cell ID {id}"), None),
            (Status::Ended, Some(End::Terminated)) => ("Script terminated".to_owned(), None),
            (Status::Ended, Some(End::Completed(Some(error)))) => {
                ("Script failed".to_owned(), Some(error.clone()))
            }
            (Status::Ended, _) => ("Script completed".to_owned(), None),
        };
        let output = observation(
            &status,
            items,
            error.as_deref(),
            observer.max_tokens,
            at.saturating_sub(observer.started),
        );
        out.push(cell_log(
            Record::Observed {
                cell: id,
                call_id: observer.call_id.clone(),
                shown: cell.shown,
                output: output.clone(),
            },
            Some(Event::ToolFinished {
                call_id: observer.call_id.clone(),
                output: output_text(&output),
                is_error: error.is_some(),
            }),
        ));
        if cell.end.is_some() {
            self.cells.remove(&id);
        }
        Happened::Output {
            call_id: observer.call_id,
            output,
        }
    }
}

impl Cell {
    fn new(call_id: String, tools: Vec<NestedTool>) -> Self {
        Self {
            call_id,
            tools,
            engine: None,
            unshown: Vec::new(),
            shown: 0,
            calls: Vec::new(),
            timers: BTreeMap::new(),
            observer: None,
            end: None,
            journal: None,
            queued: VecDeque::new(),
            unfinished: None,
        }
    }

    /// Log `input` for the cell and queue it to run in a batch after `batch`.
    fn queue(&mut self, id: u64, input: Input, at: u64, batch: u64, out: &mut Vec<LogEntry>) {
        out.push(cell_log(
            Record::Step {
                cell: id,
                at,
                input: input.clone(),
            },
            None,
        ));
        self.queued.push_back((Queued::Step(input, at), batch));
    }

    /// End the cell and log it.
    fn end(&mut self, id: u64, end: End, writes: BTreeMap<String, Value>, out: &mut Vec<LogEntry>) {
        let (error, terminated) = match &end {
            End::Completed(error) => (error.clone(), false),
            End::Terminated => (None, true),
        };
        out.push(cell_log(
            Record::Finished {
                cell: id,
                error,
                terminated,
                writes,
                unshown: self.unshown.clone(),
            },
            None,
        ));
        self.end = Some(end);
        self.engine = None;
        self.calls.clear();
        self.timers.clear();
        self.queued.clear();
    }

    /// Run the journal's launch and steps that ran through a new engine, rebuild what they
    /// produced, and queue the rest.
    ///
    /// # Assumptions
    /// The replay does exactly what the logged run did (see [`Cells::replay`]); a divergence
    /// panics.
    ///
    /// # Errors
    /// Fails when the cell's runtime cannot start.
    async fn replay(&mut self, id: u64, journal: Journal) -> Result<(), ()> {
        let Journal {
            launch,
            time_zone,
            steps,
            ran,
            retried,
            requests,
        } = journal;
        let mut emitted = Vec::new();
        let mut items = Vec::new();
        match time_zone {
            Some(time_zone) => {
                let (engine, replayed_zone, outcome) = Engine::start(launch, None)
                    .await
                    .map_err(|error| tracing::error!("Replay exec cell {id}: {error}"))?;
                assert_eq!(
                    replayed_zone, time_zone,
                    "exec cell {id} ran in time zone {time_zone}, but this host is in \
                     {replayed_zone}; its replay would diverge from the log"
                );
                self.engine = Some(engine);
                self.replay_outcome(id, outcome, &mut emitted, &mut items);
            }
            None => self.queued.push_back((Queued::Launch(launch), 0)),
        }
        for (index, (input, at)) in steps.into_iter().enumerate() {
            match &input {
                Input::Tool { id: call, .. } => self.calls.retain(|pending| pending.id != *call),
                Input::Timer { id: timer } => {
                    self.timers.remove(timer);
                }
            }
            if index >= ran {
                self.queued.push_back((Queued::Step(input, at), 0));
                continue;
            }
            let engine = self
                .engine
                .as_mut()
                .expect("a cell's steps run after its launch");
            let outcome = engine.step(input, at, None).await;
            self.replay_outcome(id, outcome, &mut emitted, &mut items);
        }
        for (call, tool, input, context) in requests {
            let made = emitted.iter().find(|(made, ..)| *made == call);
            let Some((_, made_tool, made_input)) = made else {
                panic!(
                    "exec cell {id} diverged from its log: replay never made nested call {call}"
                );
            };
            assert!(
                *made_tool == tool && *made_input == input,
                "exec cell {id} diverged from its log: replay made nested call {call} as \
                 {made_tool} {made_input:?}, but the log requested {tool} {input:?}"
            );
            if let Some(pending) = self.calls.iter_mut().find(|pending| pending.id == call) {
                pending.context = Some(context);
            }
        }
        self.unshown = items.split_off(self.shown.min(items.len()));
        if !self.queued.is_empty() {
            self.unfinished = Some(if retried {
                Unfinished::Twice
            } else {
                Unfinished::Once
            });
        }
        Ok(())
    }

    fn replay_outcome(
        &mut self,
        id: u64,
        outcome: Outcome,
        emitted: &mut Vec<(String, String, Option<Value>)>,
        items: &mut Vec<Item>,
    ) {
        if let Some(kill) = outcome.killed {
            panic!(
                "exec cell {id} diverged from its log: a step that finished when it ran stopped \
                 during replay ({})",
                kill.message()
            );
        }
        for effect in outcome.effects {
            match effect {
                Effect::Item(item) => items.push(item),
                Effect::Call {
                    id: call,
                    tool,
                    input,
                } => {
                    let name = self
                        .tools
                        .get(tool)
                        .map(|tool| tool.name.clone())
                        .unwrap_or_default();
                    emitted.push((call.clone(), name, input.clone()));
                    self.calls.push(Pending {
                        id: call,
                        tool,
                        input,
                        context: None,
                    });
                }
                Effect::Timer { id: timer, due } => {
                    self.timers.insert(timer, due);
                }
                Effect::ClearTimer(timer) => {
                    self.timers.remove(&timer);
                }
                Effect::Notify(_) | Effect::Yield => {}
                Effect::Finished { .. } => {
                    panic!(
                        "exec cell {id} diverged from its log: replay ended it, but the log never did"
                    );
                }
            }
        }
    }
}

impl Observer {
    fn new(call_id: String, at: u64, yield_time_ms: u64, max_tokens: Option<usize>) -> Self {
        Self {
            call_id,
            started: at,
            deadline: at.saturating_add(yield_timeout_ms(yield_time_ms)),
            max_tokens,
        }
    }
}

/// Codex's observation timeout (`resolve_yield_timeout`): a second's grace from ten seconds up.
fn yield_timeout_ms(yield_time_ms: u64) -> u64 {
    if yield_time_ms >= 10_000 {
        yield_time_ms.saturating_add(1_000)
    } else {
        yield_time_ms
    }
}

fn cell_log(record: Record, event: Option<Event>) -> LogEntry {
    Native::Cell(record).into_log(event)
}

/// An observation's text items, as an event shows the output.
pub(super) fn output_text(output: &Value) -> String {
    match output {
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .filter_map(|item| item["text"].as_str())
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

/// Codex's model-visible output for an observation (`handle_runtime_response` and
/// `CodeModeToolOutput::new`): the status header, the items with `Script error` after a failure,
/// truncated to `max_tokens`.
fn observation(
    status: &str,
    items: Vec<Item>,
    error: Option<&str>,
    max_tokens: Option<usize>,
    wall_ms: u64,
) -> Value {
    let mut items: Vec<ModelItem> = items.into_iter().map(model_item).collect();
    if let Some(error) = error {
        items.push(ModelItem::InputText {
            text: format!("Script error:\n{error}"),
        });
    }
    let policy = TruncationPolicy::Tokens(max_tokens.unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS));
    let mut items = if items
        .iter()
        .all(|item| matches!(item, ModelItem::InputText { .. }))
    {
        formatted_truncate_text_content_items_with_policy(&items, policy).0
    } else {
        truncate_function_output_items_with_policy(&items, policy, |url| {
            approx_tokens_from_byte_count(url.len()) as usize
        })
    };
    let seconds = ((wall_ms as f32 / 1000.0) * 10.0).round() / 10.0;
    items.insert(
        0,
        ModelItem::InputText {
            text: format!("{status}\nWall time {seconds:.1} seconds\nOutput:\n"),
        },
    );
    serde_json::to_value(items).expect("output items serialize")
}

fn model_item(item: Item) -> ModelItem {
    match item {
        Item::InputText { text } => ModelItem::InputText { text },
        Item::InputImage { image_url, detail } => ModelItem::InputImage {
            image: ImageReference::Inline { image_url },
            detail: Some(detail.map_or(DEFAULT_IMAGE_DETAIL, |detail| match detail {
                ImageDetail::Auto => ModelDetail::Auto,
                ImageDetail::Low => ModelDetail::Low,
                ImageDetail::High => ModelDetail::High,
                ImageDetail::Original => ModelDetail::Original,
            })),
        },
        Item::InputAudio { audio_url } => ModelItem::InputAudio { audio_url },
    }
}
