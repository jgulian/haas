// Adapted from OpenAI Codex (https://github.com/openai/codex), rust-v0.159.0,
// `codex-rs/code-mode-runtime/src/runtime/` and `src/v8_init.rs`. Copyright 2025 OpenAI,
// licensed under the Apache License, Version 2.0. Modified by HaaS; see
// `third_party/codex/NOTICE.haas` for the changes and `third_party/codex/LICENSE` for the license.

//! One code-mode cell's JavaScript runtime: Codex's `exec` environment (adapted from
//! `codex-rs/code-mode-runtime/src/runtime` at rust-v0.159.0, Apache-2.0) in a V8 isolate on its
//! own thread, deterministic for its [`Launch`] and ordered [`Input`]s so the log can replay it.
//! Uses the parent's `NestedTool`. Start at [`Engine::start`].
//!
//! # Properties
//! - A cell replayed from its launch and its logged inputs produces exactly the effects it
//!   produced when it ran, whatever order those inputs first arrived in.
//!   ([`src/harness/codex/code_mode/engine/tests.rs::a_cell_replayed_from_its_inputs_does_exactly_what_it_did`](https://github.com/jgulian/haas/blob/main/src/harness/codex/code_mode/engine/tests.rs))
//! - Cells running at the same time don't affect each other's effects.
//!   ([`src/harness/codex/code_mode/engine/tests.rs::concurrent_cells_do_not_affect_each_other`](https://github.com/jgulian/haas/blob/main/src/harness/codex/code_mode/engine/tests.rs))

#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, HashMap},
    ffi::c_void,
    io,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU8, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use codex_code_mode_protocol::{DEFAULT_IMAGE_DETAIL, FunctionCallOutputContentItem, ImageDetail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::{
        mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
        oneshot,
    },
    time::timeout,
};

use super::NestedTool;
use crate::{harness::image, timing::CODE_MODE_STEP_BUDGET};

/// V8 flags for every isolate in the process: no JIT and no background threads, so execution
/// (including where a deep recursion overflows) depends only on the script and its inputs.
/// The rest are Codex's own (`code-mode-runtime/src/v8_init.rs`).
const V8_FLAGS: &str = "--jitless --single-threaded --no-maglev --no-turbolev \
                        --no-turbo-inline-array-builtins";
/// ICU's default locale, so `Intl` and `toLocaleString` do not follow the host's.
const LOCALE: &str = "en-US";
/// The heap a cell may grow to before it is stopped.
const HEAP_LIMIT: usize = 1024 * 1024 * 1024;
/// Codex's `exit()` sentinel.
const EXIT_SENTINEL: &str = "__codex_code_mode_exit__";
/// Replaces the clock, randomness and GC-observable globals before the script runs.
const PRELUDE: &str = include_str!("engine/prelude.js");

const RUNNING: u8 = 0;
const DONE: u8 = 1;
const OVER_BUDGET: u8 = 2;
const OUT_OF_MEMORY: u8 = 3;

const IMAGE_HELPER_EXPECTS_MESSAGE: &str = "image expects a non-empty image URL string, an object with image_url and optional detail, or a raw MCP image block";
const AUDIO_HELPER_EXPECTS_MESSAGE: &str = "audio expects a non-empty audio URL string, an object with audio_url, or a raw MCP audio block";
const REMOTE_IMAGE_URL_ERROR: &str = "Tool call failed: remote image URLs are not supported in tool outputs. Pass a base64 data URI instead";
const INVALID_IMAGE_URL_ERROR: &str =
    "Tool call failed: invalid image output. Pass a base64 data URI instead";
const INVALID_AUDIO_URL_ERROR: &str =
    "Tool call failed: invalid audio output. Pass a base64 data URI instead";
const CODEX_IMAGE_DETAIL_META_KEY: &str = "codex/imageDetail";
/// Codex's error for a cell whose runtime died.
pub(super) const RUNTIME_ENDED: &str = "exec runtime ended unexpectedly";

/// Everything a cell starts from.
pub(super) struct Launch {
    /// The script, without its pragma line.
    pub(super) code: String,
    pub(super) tools: Vec<NestedTool>,
    /// The session's stored values when the cell starts.
    pub(super) stored: BTreeMap<String, Value>,
    pub(super) seed: u64,
    /// The time `Date` reads while the script's top level runs, in Unix milliseconds.
    pub(super) at: u64,
}

/// Something that happens to a running cell, applied in log order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(in crate::harness::codex) enum Input {
    /// A nested call's result: the JSON text its promise resolves with, or the error text it
    /// rejects with.
    Tool {
        id: String,
        result: Result<String, String>,
    },
    /// A timer the script set is due.
    Timer { id: u64 },
}

/// What a step did, in the order the script did it.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Effect {
    Item(FunctionCallOutputContentItem),
    /// A nested call; `tool` indexes [`Launch::tools`].
    Call {
        id: String,
        tool: usize,
        input: Option<Value>,
    },
    Notify(String),
    /// A timer due at `due`, in the cell's clock.
    Timer {
        id: u64,
        due: u64,
    },
    ClearTimer(u64),
    /// `yield_control()`.
    Yield,
    /// The script ended, with the stored values it wrote.
    Finished {
        error: Option<String>,
        writes: BTreeMap<String, Value>,
    },
}

/// Why a step was stopped before it finished. A stopped step's effects depend on timing, so the
/// log keeps them instead of replaying the step.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kill {
    /// The step ran longer than its budget.
    Budget,
    /// The heap reached its limit.
    Memory,
}

#[derive(Debug)]
pub(super) struct Outcome {
    pub(super) effects: Vec<Effect>,
    pub(super) killed: Option<Kill>,
}

/// A live cell. Dropping it ends the cell's thread. What a step does depends only on the launch
/// and the inputs before it: results and timers arrive only as inputs; `Date`,
/// `Intl.DateTimeFormat` given no date and `Temporal.Now` read the logged time, and
/// `Math.random` the logged seed; the JIT and V8's background threads are off; and the
/// GC-observable `WeakRef` and `FinalizationRegistry` are removed. The host's time zone still
/// shows, which the log records and a replay checks.
pub(super) struct Engine {
    commands: Option<mpsc::Sender<Command>>,
    replies: UnboundedReceiver<Reply>,
    status: Arc<AtomicU8>,
    handle: v8::IsolateHandle,
}

struct Command {
    input: Input,
    at: u64,
}

struct Reply {
    effects: Vec<Effect>,
    /// The isolate's local time zone, with the first reply only.
    time_zone: Option<String>,
}

/// Lets the heap-limit callback stop the step that ran out of memory.
struct HeapGuard {
    status: Arc<AtomicU8>,
    handle: v8::IsolateHandle,
}

struct RuntimeState {
    effects: Vec<Effect>,
    tools: Vec<NestedTool>,
    pending: HashMap<String, v8::Global<v8::PromiseResolver>>,
    timers: HashMap<u64, v8::Global<v8::Function>>,
    stored: BTreeMap<String, Value>,
    writes: BTreeMap<String, Value>,
    next_call: u64,
    next_timer: u64,
    now: u64,
    seed: [u32; 4],
    exit_requested: bool,
}

enum Completion {
    Pending,
    Finished(Option<String>),
}

impl Kill {
    /// The error a stopped cell ends with.
    pub(super) fn message(self) -> String {
        match self {
            Kill::Budget => format!(
                "exec cell stopped: a step ran longer than {} seconds",
                CODE_MODE_STEP_BUDGET.as_secs()
            ),
            // Codex's message for a runtime that died; see the code-mode deviations.
            Kill::Memory => RUNTIME_ENDED.to_owned(),
        }
    }
}

impl Engine {
    /// Start a cell and run its script's top level, stopping it after `budget` if one is given.
    /// Returns the cell, the isolate's local time zone (which `Date` uses and the host decides)
    /// and what the top level did. The script runs on the cell's own thread; this only awaits it.
    ///
    /// # Errors
    /// Fails when the host cannot start the cell's thread.
    pub(super) async fn start(
        launch: Launch,
        budget: Option<Duration>,
    ) -> Result<(Self, String, Outcome), io::Error> {
        initialize();
        let status = Arc::new(AtomicU8::new(RUNNING));
        let (commands, command_rx) = mpsc::channel::<Command>();
        let (reply_tx, replies) = unbounded_channel::<Reply>();
        let (handle_tx, handle_rx) = oneshot::channel();
        let thread_status = Arc::clone(&status);
        thread::Builder::new()
            .name("haas-code-mode-cell".into())
            .spawn(move || run(launch, thread_status, command_rx, reply_tx, handle_tx))?;
        let handle = handle_rx
            .await
            .expect("an exec cell's thread hands over its isolate before anything else");
        let mut engine = Self {
            commands: Some(commands),
            replies,
            status,
            handle,
        };
        let (reply, killed) = engine.reply(budget).await;
        let time_zone = reply.time_zone.unwrap_or_default();
        let effects = reply.effects;
        Ok((engine, time_zone, Outcome { effects, killed }))
    }

    /// Apply one input at `at` and run the script until it waits again, stopping it after
    /// `budget` if one is given.
    ///
    /// # Assumptions
    /// The cell is still running: no step has finished its script or been stopped.
    pub(super) async fn step(
        &mut self,
        input: Input,
        at: u64,
        budget: Option<Duration>,
    ) -> Outcome {
        self.status.store(RUNNING, Ordering::SeqCst);
        let sent = self
            .commands
            .as_ref()
            .is_some_and(|commands| commands.send(Command { input, at }).is_ok());
        assert!(sent, "an exec cell was stepped after its runtime ended");
        let (reply, killed) = self.reply(budget).await;
        Outcome {
            effects: reply.effects,
            killed,
        }
    }

    /// Wait for the step's reply, stopping the step once it overruns its budget.
    async fn reply(&mut self, budget: Option<Duration>) -> (Reply, Option<Kill>) {
        let reply = match budget {
            None => self.replies.recv().await,
            Some(budget) => match timeout(budget, self.replies.recv()).await {
                Ok(reply) => reply,
                Err(_) => {
                    if self
                        .status
                        .compare_exchange(RUNNING, OVER_BUDGET, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                    {
                        self.handle.terminate_execution();
                    }
                    self.replies.recv().await
                }
            },
        };
        let reply = reply.expect("an exec cell's thread replies to every step before it ends");
        let killed = match self.status.load(Ordering::SeqCst) {
            OVER_BUDGET => Some(Kill::Budget),
            OUT_OF_MEMORY => Some(Kill::Memory),
            _ => None,
        };
        if killed.is_some() {
            self.commands = None;
        }
        (reply, killed)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // A session dropped mid-step leaves the step running with no budget to stop it.
        self.handle.terminate_execution();
        // Closing the command channel ends the thread's loop between steps.
        self.commands = None;
    }
}

fn initialize() {
    static V8: OnceLock<v8::SharedRef<v8::Platform>> = OnceLock::new();
    V8.get_or_init(|| {
        v8::icu::set_common_data_77(deno_core_icudata::ICU_DATA)
            .expect("the bundled ICU data matches V8's ICU version");
        v8::icu::set_default_locale(LOCALE);
        v8::V8::set_flags_from_string(V8_FLAGS);
        let platform = v8::new_single_threaded_default_platform(false).make_shared();
        v8::V8::initialize_platform(platform.clone());
        v8::V8::initialize();
        platform
    });
}

unsafe extern "C" fn near_heap_limit(data: *mut c_void, current: usize, _initial: usize) -> usize {
    // SAFETY: `data` is the `HeapGuard` `run` leaks for exactly as long as its isolate lives.
    let guard = unsafe { &*(data as *const HeapGuard) };
    if guard
        .status
        .compare_exchange(RUNNING, OUT_OF_MEMORY, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
    {
        guard.handle.terminate_execution();
    }
    // Room for the terminated script to unwind.
    current.saturating_mul(2)
}

/// The cell's thread: start the script, then apply each command until the script ends, a step
/// is stopped, or the engine is dropped.
fn run(
    launch: Launch,
    status: Arc<AtomicU8>,
    commands: mpsc::Receiver<Command>,
    replies: UnboundedSender<Reply>,
    handle_tx: oneshot::Sender<v8::IsolateHandle>,
) {
    let params = v8::CreateParams::default().heap_limits(0, HEAP_LIMIT);
    let mut owned = v8::Isolate::new(params);
    let guard = Box::into_raw(Box::new(HeapGuard {
        status: Arc::clone(&status),
        handle: owned.thread_safe_handle(),
    }));
    owned.add_near_heap_limit_callback(near_heap_limit, guard as *mut c_void);
    owned.set_host_import_module_dynamically_callback(dynamic_import_callback);
    if handle_tx.send(owned.thread_safe_handle()).is_ok() {
        drive(&mut owned, launch, &status, &commands, &replies);
    }
    drop(owned);
    // SAFETY: the isolate that held this pointer is gone.
    drop(unsafe { Box::from_raw(guard) });
}

fn drive(
    isolate: &mut v8::OwnedIsolate,
    launch: Launch,
    status: &AtomicU8,
    commands: &mpsc::Receiver<Command>,
    replies: &UnboundedSender<Reply>,
) {
    v8::scope!(let scope, isolate);
    let context = v8::Context::new(scope, Default::default());
    let scope = &mut v8::ContextScope::new(scope, context);
    scope.set_slot(RuntimeState {
        effects: Vec::new(),
        tools: launch.tools,
        pending: HashMap::new(),
        timers: HashMap::new(),
        stored: launch.stored,
        writes: BTreeMap::new(),
        next_call: 1,
        next_timer: 1,
        now: launch.at,
        seed: seed_words(launch.seed),
        exit_requested: false,
    });

    let time_zone =
        run_script(scope, "Intl.DateTimeFormat().resolvedOptions().timeZone").unwrap_or_default();
    let mut completion =
        match install_globals(scope).and_then(|()| run_script(scope, PRELUDE).map(|_| ())) {
            Ok(()) => evaluate_main_module(scope, &launch.code),
            Err(error) => Err(error),
        };
    let mut first = Some(time_zone);
    loop {
        let finished = match completion {
            Ok(Some(ref promise)) => match completion_state(scope, Some(promise)) {
                Completion::Pending => false,
                Completion::Finished(error) => {
                    push_finished(scope, error);
                    true
                }
            },
            Ok(None) => {
                push_finished(scope, None);
                true
            }
            Err(ref error) => {
                push_finished(scope, Some(error.clone()));
                true
            }
        };
        let effects = RuntimeState::of(scope)
            .map(|state| std::mem::take(&mut state.effects))
            .unwrap_or_default();
        let stopped = status
            .compare_exchange(RUNNING, DONE, Ordering::SeqCst, Ordering::SeqCst)
            .is_err();
        let effects = if stopped {
            // The script ended mid-step; drop the end its termination caused.
            effects
                .into_iter()
                .filter(|effect| !matches!(effect, Effect::Finished { .. }))
                .collect()
        } else {
            effects
        };
        let reply = Reply {
            effects,
            time_zone: first.take(),
        };
        if replies.send(reply).is_err() || finished || stopped {
            return;
        }
        let Ok(command) = commands.recv() else {
            return;
        };
        if let Some(state) = RuntimeState::of(scope) {
            state.now = command.at;
        }
        let promise = match completion {
            Ok(Some(promise)) => promise,
            _ => return,
        };
        completion = match command.input.apply(scope) {
            Ok(()) => {
                scope.perform_microtask_checkpoint();
                Ok(Some(promise))
            }
            Err(error) => Err(error),
        };
    }
}

impl RuntimeState {
    fn of<'a>(scope: &'a mut v8::PinScope<'_, '_>) -> Option<&'a mut Self> {
        scope.get_slot_mut::<Self>()
    }
}

fn push_finished(scope: &mut v8::PinScope<'_, '_>, error: Option<String>) {
    if let Some(state) = RuntimeState::of(scope) {
        let writes = std::mem::take(&mut state.writes);
        state.effects.push(Effect::Finished { error, writes });
    }
}

/// Four PRNG words from the logged seed (SplitMix64).
fn seed_words(seed: u64) -> [u32; 4] {
    let mut state = seed;
    let mut next = || {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };
    let (a, b) = (next(), next());
    [a as u32, (a >> 32) as u32, b as u32, (b >> 32) as u32]
}

impl Input {
    fn apply(self, scope: &mut v8::PinScope<'_, '_>) -> Result<(), String> {
        match self {
            Self::Tool { id, result } => resolve_tool(scope, &id, result),
            Self::Timer { id } => fire_timer(scope, id),
        }
    }
}

/// Run a classic script and return its result as text.
fn run_script(scope: &mut v8::PinScope<'_, '_>, source: &str) -> Result<String, String> {
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let mut tc = tc.init();
    let source = v8::String::new(&tc, source)
        .ok_or_else(|| "failed to allocate the exec prelude".to_owned())?;
    let script = v8::Script::compile(&tc, source, None);
    let result = script.and_then(|script| script.run(&tc));
    match result {
        Some(value) => Ok(value.to_rust_string_lossy(&tc)),
        None => Err(tc
            .exception()
            .map(|exception| value_to_error_text(&mut tc, exception))
            .unwrap_or_else(|| "unknown code mode exception".to_owned())),
    }
}

fn install_globals(scope: &mut v8::PinScope<'_, '_>) -> Result<(), String> {
    let global = scope.get_current_context().global(scope);
    for name in ["console", "Atomics", "SharedArrayBuffer", "WebAssembly"] {
        delete_global(scope, global, name)?;
    }

    let tools = build_tools_object(scope)?;
    let all_tools = build_all_tools_value(scope)?;
    set_global(scope, global, "tools", tools.into())?;
    set_global(scope, global, "ALL_TOOLS", all_tools)?;
    install(scope, global, "clearTimeout", clear_timeout_callback)?;
    install(scope, global, "setTimeout", set_timeout_callback)?;
    install(scope, global, "text", text_callback)?;
    install(scope, global, "image", image_callback)?;
    install(scope, global, "audio", audio_callback)?;
    install(scope, global, "generatedImage", generated_image_callback)?;
    install(scope, global, "store", store_callback)?;
    install(scope, global, "load", load_callback)?;
    install(scope, global, "notify", notify_callback)?;
    install(scope, global, "yield_control", yield_control_callback)?;
    install(scope, global, "exit", exit_callback)?;
    install(scope, global, "__haasNow", now_callback)?;
    install(scope, global, "__haasSeed", seed_callback)?;
    Ok(())
}

fn build_tools_object<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<v8::Local<'s, v8::Object>, String> {
    let tools = v8::Object::new(scope);
    let names: Vec<String> = RuntimeState::of(scope)
        .map(|state| {
            state
                .tools
                .iter()
                .map(|tool| tool.global_name.clone())
                .collect()
        })
        .unwrap_or_default();
    for (index, name) in names.iter().enumerate() {
        let name = v8::String::new(scope, name)
            .ok_or_else(|| "failed to allocate tool name".to_owned())?;
        let data = v8::String::new(scope, &index.to_string())
            .ok_or_else(|| "failed to allocate tool callback data".to_owned())?;
        let template = v8::FunctionTemplate::builder(tool_callback)
            .data(data.into())
            .build(scope);
        let function = template
            .get_function(scope)
            .ok_or_else(|| "failed to create tool function".to_owned())?;
        tools.set(scope, name.into(), function.into());
    }
    Ok(tools)
}

fn build_all_tools_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<v8::Local<'s, v8::Value>, String> {
    let tools: Vec<(String, String)> = RuntimeState::of(scope)
        .map(|state| {
            state
                .tools
                .iter()
                .map(|tool| (tool.global_name.clone(), tool.description.clone()))
                .collect()
        })
        .unwrap_or_default();
    let array = v8::Array::new(scope, tools.len() as i32);
    let name_key = v8::String::new(scope, "name")
        .ok_or_else(|| "failed to allocate ALL_TOOLS name key".to_owned())?;
    let description_key = v8::String::new(scope, "description")
        .ok_or_else(|| "failed to allocate ALL_TOOLS description key".to_owned())?;
    for (index, (name, description)) in tools.iter().enumerate() {
        let item = v8::Object::new(scope);
        let name = v8::String::new(scope, name)
            .ok_or_else(|| "failed to allocate ALL_TOOLS name".to_owned())?;
        let description = v8::String::new(scope, description)
            .ok_or_else(|| "failed to allocate ALL_TOOLS description".to_owned())?;
        if item.set(scope, name_key.into(), name.into()) != Some(true) {
            return Err("failed to set ALL_TOOLS name".to_owned());
        }
        if item.set(scope, description_key.into(), description.into()) != Some(true) {
            return Err("failed to set ALL_TOOLS description".to_owned());
        }
        if array.set_index(scope, index as u32, item.into()) != Some(true) {
            return Err("failed to append ALL_TOOLS metadata".to_owned());
        }
    }
    Ok(array.into())
}

/// Set a global helper function named `name`.
fn install<'s, F>(
    scope: &mut v8::PinScope<'s, '_>,
    global: v8::Local<'s, v8::Object>,
    name: &str,
    callback: F,
) -> Result<(), String>
where
    F: v8::MapFnTo<v8::FunctionCallback>,
{
    let key =
        v8::String::new(scope, name).ok_or_else(|| "failed to allocate helper name".to_owned())?;
    let template = v8::FunctionTemplate::builder(callback)
        .data(key.into())
        .build(scope);
    let function = template
        .get_function(scope)
        .ok_or_else(|| "failed to create helper function".to_owned())?;
    set_global(scope, global, name, function.into())
}

fn set_global<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    global: v8::Local<'s, v8::Object>,
    name: &str,
    value: v8::Local<'s, v8::Value>,
) -> Result<(), String> {
    let key = v8::String::new(scope, name)
        .ok_or_else(|| format!("failed to allocate global `{name}`"))?;
    if global.set(scope, key.into(), value) == Some(true) {
        Ok(())
    } else {
        Err(format!("failed to set global `{name}`"))
    }
}

fn delete_global<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    global: v8::Local<'s, v8::Object>,
    name: &str,
) -> Result<(), String> {
    let key = v8::String::new(scope, name)
        .ok_or_else(|| format!("failed to allocate global `{name}`"))?;
    if global.delete(scope, key.into()) == Some(true) {
        Ok(())
    } else {
        Err(format!("failed to remove global `{name}`"))
    }
}

fn evaluate_main_module(
    scope: &mut v8::PinScope<'_, '_>,
    source_text: &str,
) -> Result<Option<v8::Global<v8::Promise>>, String> {
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let mut tc = tc.init();
    let source = v8::String::new(&tc, source_text)
        .ok_or_else(|| "failed to allocate exec source".to_owned())?;
    let origin = script_origin(&mut tc, "exec_main.mjs")?;
    let mut source = v8::script_compiler::Source::new(source, Some(&origin));
    let module = v8::script_compiler::compile_module(&tc, &mut source).ok_or_else(|| {
        tc.exception()
            .map(|exception| value_to_error_text(&mut tc, exception))
            .unwrap_or_else(|| "unknown code mode exception".to_owned())
    })?;
    module
        .instantiate_module(&tc, resolve_module_callback)
        .ok_or_else(|| {
            tc.exception()
                .map(|exception| value_to_error_text(&mut tc, exception))
                .unwrap_or_else(|| "unknown code mode exception".to_owned())
        })?;
    let result = match module.evaluate(&tc) {
        Some(result) => result,
        None => {
            if let Some(exception) = tc.exception() {
                if is_exit_exception(&mut tc, exception) {
                    return Ok(None);
                }
                return Err(value_to_error_text(&mut tc, exception));
            }
            return Err("unknown code mode exception".to_owned());
        }
    };
    tc.perform_microtask_checkpoint();
    if result.is_promise() {
        let promise = v8::Local::<v8::Promise>::try_from(result)
            .map_err(|_| "failed to read exec promise".to_owned())?;
        return Ok(Some(v8::Global::new(&tc, promise)));
    }
    Ok(None)
}

fn is_exit_exception(
    scope: &mut v8::PinScope<'_, '_>,
    exception: v8::Local<'_, v8::Value>,
) -> bool {
    RuntimeState::of(scope).is_some_and(|state| state.exit_requested)
        && exception.is_string()
        && exception.to_rust_string_lossy(scope) == EXIT_SENTINEL
}

fn completion_state(
    scope: &mut v8::PinScope<'_, '_>,
    promise: Option<&v8::Global<v8::Promise>>,
) -> Completion {
    let Some(promise) = promise else {
        return Completion::Finished(None);
    };
    let promise = v8::Local::new(scope, promise);
    match promise.state() {
        v8::PromiseState::Pending => Completion::Pending,
        v8::PromiseState::Fulfilled => Completion::Finished(None),
        v8::PromiseState::Rejected => {
            let result = promise.result(scope);
            if is_exit_exception(scope, result) {
                Completion::Finished(None)
            } else {
                Completion::Finished(Some(value_to_error_text(scope, result)))
            }
        }
    }
}

fn resolve_tool(
    scope: &mut v8::PinScope<'_, '_>,
    id: &str,
    result: Result<String, String>,
) -> Result<(), String> {
    let resolver = RuntimeState::of(scope)
        .and_then(|state| state.pending.remove(id))
        .ok_or_else(|| format!("unknown tool call `{id}`"))?;
    v8::scope!(let scope, scope);
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let mut tc = tc.init();
    let resolver = v8::Local::new(&tc, &resolver);
    match result {
        Ok(json) => {
            let json = v8::String::new(&tc, &json)
                .ok_or_else(|| "failed to serialize tool response".to_owned())?;
            let value = v8::json::parse(&tc, json)
                .ok_or_else(|| "failed to serialize tool response".to_owned())?;
            resolver.resolve(&tc, value);
        }
        Err(error_text) => {
            let value = v8::String::new(&tc, &error_text)
                .ok_or_else(|| "failed to allocate tool error".to_owned())?;
            resolver.reject(&tc, value.into());
        }
    }
    if tc.has_caught() {
        return Err(tc
            .exception()
            .map(|exception| value_to_error_text(&mut tc, exception))
            .unwrap_or_else(|| "unknown code mode exception".to_owned()));
    }
    Ok(())
}

fn fire_timer(scope: &mut v8::PinScope<'_, '_>, id: u64) -> Result<(), String> {
    let Some(callback) = RuntimeState::of(scope).and_then(|state| state.timers.remove(&id)) else {
        return Ok(());
    };
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let mut tc = tc.init();
    let callback = v8::Local::new(&tc, &callback);
    let receiver = v8::undefined(&tc).into();
    let _ = callback.call(&tc, receiver, &[]);
    if tc.has_caught() {
        return Err(tc
            .exception()
            .map(|exception| value_to_error_text(&mut tc, exception))
            .unwrap_or_else(|| "unknown code mode exception".to_owned()));
    }
    Ok(())
}

fn script_origin<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    resource_name: &str,
) -> Result<v8::ScriptOrigin<'s>, String> {
    let name = v8::String::new(scope, resource_name)
        .ok_or_else(|| "failed to allocate script origin".to_owned())?;
    let source_map_url = v8::String::new(scope, resource_name)
        .ok_or_else(|| "failed to allocate source map url".to_owned())?;
    Ok(v8::ScriptOrigin::new(
        scope,
        name.into(),
        0,
        0,
        true,
        0,
        Some(source_map_url.into()),
        true,
        false,
        true,
        None,
    ))
}

fn resolve_module_callback<'s>(
    context: v8::Local<'s, v8::Context>,
    specifier: v8::Local<'s, v8::String>,
    _import_attributes: v8::Local<'s, v8::FixedArray>,
    _referrer: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Module>> {
    v8::callback_scope!(unsafe scope, context);
    let specifier = specifier.to_rust_string_lossy(scope);
    reject_import(scope, &specifier);
    None
}

fn dynamic_import_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    _host_defined_options: v8::Local<'s, v8::Data>,
    _resource_name: v8::Local<'s, v8::Value>,
    specifier: v8::Local<'s, v8::String>,
    _import_attributes: v8::Local<'s, v8::FixedArray>,
) -> Option<v8::Local<'s, v8::Promise>> {
    let specifier = specifier.to_rust_string_lossy(scope);
    let resolver = v8::PromiseResolver::new(scope)?;
    reject_import(scope, &specifier);
    let error = v8::String::new(scope, "unsupported import in exec")
        .map(Into::into)
        .unwrap_or_else(|| v8::undefined(scope).into());
    resolver.reject(scope, error);
    Some(resolver.get_promise(scope))
}

/// Codex resolves no module: every import throws.
fn reject_import(scope: &mut v8::PinScope<'_, '_>, specifier: &str) {
    match v8::String::new(scope, &format!("Unsupported import in exec: {specifier}")) {
        Some(message) => scope.throw_exception(message.into()),
        None => scope.throw_exception(v8::undefined(scope).into()),
    };
}

fn tool_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let Ok(tool) = args.data().to_rust_string_lossy(scope).parse::<usize>() else {
        throw_type_error(scope, "invalid tool callback data");
        return;
    };
    let input = if args.length() == 0 {
        Ok(None)
    } else {
        v8_value_to_json(scope, args.get(0))
    };
    let input = match input {
        Ok(input) => input,
        Err(error_text) => {
            throw_type_error(scope, &error_text);
            return;
        }
    };
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        throw_type_error(scope, "failed to create tool promise");
        return;
    };
    let promise = resolver.get_promise(scope);
    let resolver = v8::Global::new(scope, resolver);
    if RuntimeState::of(scope).is_none_or(|state| tool >= state.tools.len()) {
        throw_type_error(scope, "tool callback data is out of range");
        return;
    }
    let Some(state) = RuntimeState::of(scope) else {
        return;
    };
    let id = format!("tool-{}", state.next_call);
    state.next_call = state.next_call.saturating_add(1);
    state.pending.insert(id.clone(), resolver);
    state.effects.push(Effect::Call { id, tool, input });
    retval.set(promise.into());
}

impl Effect {
    /// Record what the running script just did.
    fn record(self, scope: &mut v8::PinScope<'_, '_>) {
        if let Some(state) = RuntimeState::of(scope) {
            state.effects.push(self);
        }
    }
}

fn text_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let value = if args.length() == 0 {
        v8::undefined(scope).into()
    } else {
        args.get(0)
    };
    let text = match serialize_output_text(scope, value) {
        Ok(text) => text,
        Err(error_text) => {
            throw_type_error(scope, &error_text);
            return;
        }
    };
    Effect::Item(FunctionCallOutputContentItem::InputText { text }).record(scope);
    retval.set(v8::undefined(scope).into());
}

fn audio_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let value = if args.length() == 0 {
        v8::undefined(scope).into()
    } else {
        args.get(0)
    };
    let Ok(item) = normalize_output_audio(scope, value) else {
        return;
    };
    Effect::Item(item).record(scope);
    retval.set(v8::undefined(scope).into());
}

fn image_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let value = if args.length() == 0 {
        v8::undefined(scope).into()
    } else {
        args.get(0)
    };
    let detail_override = if args.length() < 2 {
        None
    } else {
        let detail = args.get(1);
        if detail.is_string() {
            Some(detail.to_rust_string_lossy(scope))
        } else if detail.is_null() || detail.is_undefined() {
            None
        } else {
            throw_type_error(scope, "image detail must be a string when provided");
            return;
        }
    };
    let Ok(item) = normalize_output_image(scope, value, detail_override) else {
        return;
    };
    Effect::Item(item).record(scope);
    retval.set(v8::undefined(scope).into());
}

fn generated_image_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let value = if args.length() == 0 {
        v8::undefined(scope).into()
    } else {
        args.get(0)
    };
    let output_hint = match generated_image_output_hint(scope, value) {
        Ok(output_hint) => output_hint,
        Err(error_text) => {
            throw_type_error(scope, &error_text);
            return;
        }
    };
    let Ok(item) = normalize_output_image(scope, value, None) else {
        return;
    };
    Effect::Item(item).record(scope);
    if let Some(text) = output_hint {
        Effect::Item(FunctionCallOutputContentItem::InputText { text }).record(scope);
    }
    retval.set(v8::undefined(scope).into());
}

fn generated_image_output_hint(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
) -> Result<Option<String>, String> {
    let object = v8::Local::<v8::Object>::try_from(value)
        .map_err(|_| "generatedImage expects an image generation result object".to_owned())?;
    let key = v8::String::new(scope, "output_hint")
        .ok_or_else(|| "failed to allocate generatedImage helper keys".to_owned())?;
    let output_hint = object
        .get(scope, key.into())
        .ok_or_else(|| "failed to read generatedImage output_hint".to_owned())?;
    if output_hint.is_undefined() {
        return Ok(None);
    }
    if !output_hint.is_string() {
        return Err("generatedImage output_hint must be a string when provided".to_owned());
    }
    Ok(Some(output_hint.to_rust_string_lossy(scope)))
}

fn store_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    _retval: v8::ReturnValue<v8::Value>,
) {
    let key = match args.get(0).to_string(scope) {
        Some(key) => key.to_rust_string_lossy(scope),
        None => {
            throw_type_error(scope, "store key must be a string");
            return;
        }
    };
    let value = match v8_value_to_json(scope, args.get(1)) {
        Ok(Some(value)) => value,
        Ok(None) => {
            throw_type_error(
                scope,
                &format!("Unable to store {key:?}. Only plain serializable objects can be stored."),
            );
            return;
        }
        Err(error_text) => {
            throw_type_error(scope, &error_text);
            return;
        }
    };
    if let Some(state) = RuntimeState::of(scope) {
        state.stored.insert(key.clone(), value.clone());
        state.writes.insert(key, value);
    }
}

fn load_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let key = match args.get(0).to_string(scope) {
        Some(key) => key.to_rust_string_lossy(scope),
        None => {
            throw_type_error(scope, "load key must be a string");
            return;
        }
    };
    let Some(value) = RuntimeState::of(scope).and_then(|state| state.stored.get(&key).cloned())
    else {
        retval.set(v8::undefined(scope).into());
        return;
    };
    let Some(value) = json_to_v8(scope, &value) else {
        throw_type_error(scope, "failed to load stored value");
        return;
    };
    retval.set(value);
}

fn notify_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let value = if args.length() == 0 {
        v8::undefined(scope).into()
    } else {
        args.get(0)
    };
    let text = match serialize_output_text(scope, value) {
        Ok(text) => text,
        Err(error_text) => {
            throw_type_error(scope, &error_text);
            return;
        }
    };
    if text.trim().is_empty() {
        throw_type_error(scope, "notify expects non-empty text");
        return;
    }
    Effect::Notify(text).record(scope);
    retval.set(v8::undefined(scope).into());
}

fn set_timeout_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let callback = args.get(0);
    let Ok(callback) = v8::Local::<v8::Function>::try_from(callback) else {
        throw_type_error(scope, "setTimeout expects a function callback");
        return;
    };
    let delay = args
        .get(1)
        .number_value(scope)
        .map(normalize_delay_ms)
        .unwrap_or(0);
    let callback = v8::Global::new(scope, callback);
    let Some(state) = RuntimeState::of(scope) else {
        throw_type_error(scope, "runtime state unavailable");
        return;
    };
    let id = state.next_timer;
    state.next_timer = state.next_timer.saturating_add(1);
    state.timers.insert(id, callback);
    let due = state.now.saturating_add(delay);
    state.effects.push(Effect::Timer { id, due });
    retval.set(v8::Number::new(scope, id as f64).into());
}

fn clear_timeout_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    if args.length() > 0 && !args.get(0).is_null_or_undefined() {
        let Some(id) = args.get(0).number_value(scope) else {
            throw_type_error(scope, "clearTimeout expects a numeric timeout id");
            return;
        };
        if id.is_finite() && id > 0.0 {
            let id = id.trunc().min(u64::MAX as f64) as u64;
            if let Some(state) = RuntimeState::of(scope)
                && state.timers.remove(&id).is_some()
            {
                state.effects.push(Effect::ClearTimer(id));
            }
        }
    }
    retval.set(v8::undefined(scope).into());
}

fn normalize_delay_ms(delay_ms: f64) -> u64 {
    if !delay_ms.is_finite() || delay_ms <= 0.0 {
        0
    } else {
        delay_ms.trunc().min(u64::MAX as f64) as u64
    }
}

fn yield_control_callback(
    scope: &mut v8::PinScope<'_, '_>,
    _args: v8::FunctionCallbackArguments,
    _retval: v8::ReturnValue<v8::Value>,
) {
    Effect::Yield.record(scope);
}

fn exit_callback(
    scope: &mut v8::PinScope<'_, '_>,
    _args: v8::FunctionCallbackArguments,
    _retval: v8::ReturnValue<v8::Value>,
) {
    if let Some(state) = RuntimeState::of(scope) {
        state.exit_requested = true;
    }
    if let Some(error) = v8::String::new(scope, EXIT_SENTINEL) {
        scope.throw_exception(error.into());
    }
}

/// The step's logged time, which the prelude's `Date` reads.
fn now_callback(
    scope: &mut v8::PinScope<'_, '_>,
    _args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let now = RuntimeState::of(scope).map_or(0, |state| state.now);
    retval.set(v8::Number::new(scope, now as f64).into());
}

/// The cell's PRNG seed words, which the prelude's `Math.random` reads once.
fn seed_callback(
    scope: &mut v8::PinScope<'_, '_>,
    _args: v8::FunctionCallbackArguments,
    mut retval: v8::ReturnValue<v8::Value>,
) {
    let seed = RuntimeState::of(scope).map_or([0; 4], |state| state.seed);
    let array = v8::Array::new(scope, 4);
    for (index, word) in seed.iter().enumerate() {
        let word = v8::Number::new(scope, f64::from(*word));
        array.set_index(scope, index as u32, word.into());
    }
    retval.set(array.into());
}

fn serialize_output_text(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
) -> Result<String, String> {
    if value.is_undefined()
        || value.is_null()
        || value.is_boolean()
        || value.is_number()
        || value.is_big_int()
        || value.is_string()
    {
        return Ok(value.to_rust_string_lossy(scope));
    }
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let mut tc = tc.init();
    if let Some(stringified) = v8::json::stringify(&tc, value) {
        return Ok(stringified.to_rust_string_lossy(&tc));
    }
    if tc.has_caught() {
        return Err(tc
            .exception()
            .map(|exception| value_to_error_text(&mut tc, exception))
            .unwrap_or_else(|| "unknown code mode exception".to_owned()));
    }
    Ok(value.to_rust_string_lossy(&tc))
}

fn normalize_output_image(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
    detail_override: Option<String>,
) -> Result<FunctionCallOutputContentItem, ()> {
    let result = (|| -> Result<FunctionCallOutputContentItem, String> {
        let (image_url, detail) = if value.is_string() {
            (value.to_rust_string_lossy(scope), None)
        } else if value.is_object() && !value.is_array() {
            let object = v8::Local::<v8::Object>::try_from(value)
                .map_err(|_| IMAGE_HELPER_EXPECTS_MESSAGE.to_owned())?;
            match parse_non_mcp_output_image(scope, object)? {
                Some(image) => image,
                None => parse_mcp_output_image(scope, value)?,
            }
        } else {
            return Err(IMAGE_HELPER_EXPECTS_MESSAGE.to_owned());
        };
        if image_url.is_empty() {
            return Err(IMAGE_HELPER_EXPECTS_MESSAGE.to_owned());
        }
        let Some((scheme, _)) = image_url.split_once(':') else {
            return Err(INVALID_IMAGE_URL_ERROR.to_owned());
        };
        if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
            return Err(REMOTE_IMAGE_URL_ERROR.to_owned());
        }
        // HaaS: a `view_image` result holds a reference to the stored image, not its bytes.
        if !scheme.eq_ignore_ascii_case("data") && !image_url.starts_with(image::SCHEME) {
            return Err(INVALID_IMAGE_URL_ERROR.to_owned());
        }
        let detail = match detail_override.or(detail) {
            Some(detail) => Some(match detail.to_ascii_lowercase().as_str() {
                "auto" => ImageDetail::Auto,
                "low" => ImageDetail::Low,
                "high" => ImageDetail::High,
                "original" => ImageDetail::Original,
                _ => {
                    return Err("image detail must be one of: auto, low, high, original".to_owned());
                }
            }),
            None => Some(DEFAULT_IMAGE_DETAIL),
        };
        Ok(FunctionCallOutputContentItem::InputImage { image_url, detail })
    })();
    result.map_err(|error_text| throw_type_error(scope, &error_text))
}

fn parse_non_mcp_output_image(
    scope: &mut v8::PinScope<'_, '_>,
    object: v8::Local<'_, v8::Object>,
) -> Result<Option<(String, Option<String>)>, String> {
    let image_url_key = v8::String::new(scope, "image_url")
        .ok_or_else(|| "failed to allocate image helper keys".to_owned())?;
    let Some(image_url) = object.get(scope, image_url_key.into()) else {
        return Ok(None);
    };
    if image_url.is_undefined() {
        return Ok(None);
    }
    if !image_url.is_string() {
        return Err(IMAGE_HELPER_EXPECTS_MESSAGE.to_owned());
    }
    let detail_key = v8::String::new(scope, "detail")
        .ok_or_else(|| "failed to allocate image helper keys".to_owned())?;
    let detail = match object.get(scope, detail_key.into()) {
        Some(value) if value.is_string() => Some(value.to_rust_string_lossy(scope)),
        Some(value) if value.is_null() || value.is_undefined() => None,
        Some(_) => return Err("image detail must be a string when provided".to_owned()),
        None => None,
    };
    Ok(Some((image_url.to_rust_string_lossy(scope), detail)))
}

/// A raw MCP content block of `kind` (`image` or `audio`) as a data URL, with its object.
fn mcp_block_url(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
    kind: &str,
    expects: &str,
) -> Result<(String, serde_json::Map<String, Value>), String> {
    let Some(Value::Object(block)) = v8_value_to_json(scope, value)? else {
        return Err(expects.to_owned());
    };
    let Some(block_type) = block.get("type").and_then(Value::as_str) else {
        return Err(expects.to_owned());
    };
    if block_type != kind {
        return Err(format!(
            "{kind} only accepts MCP {kind} blocks, got \"{block_type}\""
        ));
    }
    let data = block
        .get("data")
        .and_then(Value::as_str)
        .filter(|data| !data.is_empty())
        .ok_or_else(|| format!("{kind} expected MCP {kind} data"))?;
    let url = if data.to_ascii_lowercase().starts_with("data:") {
        data.to_owned()
    } else {
        let mime_type = block
            .get("mimeType")
            .or_else(|| block.get("mime_type"))
            .and_then(Value::as_str)
            .filter(|mime_type| !mime_type.is_empty())
            .unwrap_or("application/octet-stream");
        format!("data:{mime_type};base64,{data}")
    };
    Ok((url, block))
}

fn parse_mcp_output_image(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
) -> Result<(String, Option<String>), String> {
    let (image_url, block) = mcp_block_url(scope, value, "image", IMAGE_HELPER_EXPECTS_MESSAGE)?;
    let detail = block
        .get("_meta")
        .and_then(Value::as_object)
        .and_then(|meta| meta.get(CODEX_IMAGE_DETAIL_META_KEY))
        .and_then(Value::as_str)
        .filter(|detail| matches!(*detail, "auto" | "low" | "high" | "original"))
        .map(str::to_owned);
    Ok((image_url, detail))
}

fn normalize_output_audio(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
) -> Result<FunctionCallOutputContentItem, ()> {
    let result = (|| -> Result<FunctionCallOutputContentItem, String> {
        let audio_url = if value.is_string() {
            value.to_rust_string_lossy(scope)
        } else if value.is_object() && !value.is_array() {
            let object = v8::Local::<v8::Object>::try_from(value)
                .map_err(|_| AUDIO_HELPER_EXPECTS_MESSAGE.to_owned())?;
            let key = v8::String::new(scope, "audio_url")
                .ok_or_else(|| "failed to allocate audio helper keys".to_owned())?;
            match object.get(scope, key.into()) {
                Some(url) if url.is_string() => url.to_rust_string_lossy(scope),
                Some(url) if !url.is_undefined() => {
                    return Err(AUDIO_HELPER_EXPECTS_MESSAGE.to_owned());
                }
                _ => mcp_block_url(scope, value, "audio", AUDIO_HELPER_EXPECTS_MESSAGE)?.0,
            }
        } else {
            return Err(AUDIO_HELPER_EXPECTS_MESSAGE.to_owned());
        };
        if audio_url.is_empty() {
            return Err(AUDIO_HELPER_EXPECTS_MESSAGE.to_owned());
        }
        let Some((scheme, _)) = audio_url.split_once(':') else {
            return Err(INVALID_AUDIO_URL_ERROR.to_owned());
        };
        if !scheme.eq_ignore_ascii_case("data") {
            return Err(INVALID_AUDIO_URL_ERROR.to_owned());
        }
        Ok(FunctionCallOutputContentItem::InputAudio { audio_url })
    })();
    result.map_err(|error_text| throw_type_error(scope, &error_text))
}

fn v8_value_to_json(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
) -> Result<Option<Value>, String> {
    // V8 stringifies undefined as the non-JSON text "undefined".
    if value.is_undefined() {
        return Ok(None);
    }
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let mut tc = tc.init();
    let Some(stringified) = v8::json::stringify(&tc, value) else {
        if tc.has_caught() {
            return Err(tc
                .exception()
                .map(|exception| value_to_error_text(&mut tc, exception))
                .unwrap_or_else(|| "unknown code mode exception".to_owned()));
        }
        return Ok(None);
    };
    serde_json::from_str(&stringified.to_rust_string_lossy(&tc))
        .map(Some)
        .map_err(|error| format!("failed to serialize JavaScript value: {error}"))
}

fn json_to_v8<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: &Value,
) -> Option<v8::Local<'s, v8::Value>> {
    let json = serde_json::to_string(value).ok()?;
    let json = v8::String::new(scope, &json)?;
    v8::json::parse(scope, json)
}

fn value_to_error_text(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<'_, v8::Value>,
) -> String {
    if value.is_object()
        && let Ok(object) = v8::Local::<v8::Object>::try_from(value)
        && let Some(key) = v8::String::new(scope, "stack")
        && let Some(stack) = object.get(scope, key.into())
        && stack.is_string()
    {
        return stack.to_rust_string_lossy(scope);
    }
    value.to_rust_string_lossy(scope)
}

fn throw_type_error(scope: &mut v8::PinScope<'_, '_>, message: &str) {
    if let Some(message) = v8::String::new(scope, message) {
        scope.throw_exception(message.into());
    }
}
