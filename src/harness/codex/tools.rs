//! Codex's native tools as HaaS runs them (codex-cli 0.159.0): `exec_command`, `write_stdin` and
//! `apply_patch` become one workspace call each, `view_image` reads its file into the file store,
//! the multi-agent v1 tools become agent requests,
//! `request_user_input_async` becomes a client tool call, `clock.curr_time` reads the workspace's
//! clock, and `clock.sleep` is answered here. Each result is formatted into Codex's exact output:
//! model text for a direct call, or the JSON a script's promise resolves with for a call `exec`
//! makes. Used by the Codex harness and `code_mode`; start at [`plan`] and [`plan_nested`].
//!
//! # Deviations
//! Each is a stable error from [`unsupported`] or the v2 target check, returned as the call's
//! result where native Codex would act:
//! - A multi-agent v2 `spawn_agent` with a numeric `fork_turns`: HaaS forks all of a thread's
//!   history or none of it.
//! - A v2 target outside the caller's own children (its parent, a sibling, a grandchild).
//! - v2 `list_agents` lists only the caller's children, where Codex lists the whole agent tree,
//!   root included.
//! - A tool the model was never offered.

#[cfg(test)]
mod tests;

use std::io;

use chrono::{DateTime, Utc};
use codex_code_mode_protocol::CodeModeToolKind;
use codex_protocol::{AgentPath, openai_models::ReasoningEffort};
use codex_utils_image::PromptImageMode;
use codex_utils_output_truncation::{TruncationPolicy, truncate_text};
use codex_utils_string::{
    approx_bytes_for_tokens, approx_token_count, approx_tokens_from_byte_count,
    truncate_middle_chars, truncate_middle_with_token_budget,
};
use rustix::io::Errno;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::code_mode::NestedTool;
use crate::{
    database::ThreadId,
    harness::image::Image,
    tools::{
        AfterExit, AgentInput, AgentRequest, AgentResponse, AgentSpawn, AgentState, AgentStatus,
        CommandResult, FileError, Fork, ShellRequest, ToolCall, WorkspaceTool, WriteStdinRequest,
    },
};

/// The tool whose calls are questions the client answers later, after the call has its output.
pub(super) const ASYNC_QUESTION: &str = "request_user_input_async";
/// `request_user_input_async`'s immediate output.
pub(super) const ACCEPTED: &str = r#"{"accepted":true}"#;
/// The shell `exec_command` runs commands with when the model names none.
const SHELL: &str = "/bin/bash";
const MIN_YIELD_TIME_MS: u64 = 250;
const MAX_YIELD_TIME_MS: u64 = 30_000;
const MIN_EMPTY_YIELD_TIME_MS: u64 = 5_000;
const MAX_WRITE_STDIN_YIELD_TIME_MS: u64 = 300_000;
const DEFAULT_MAX_OUTPUT_TOKENS: usize = 10_000;
const OUTPUT_MAX_BYTES: usize = 1024 * 1024;
const MIN_WAIT_TIMEOUT_MS: i64 = 10_000;
const DEFAULT_WAIT_TIMEOUT_MS: i64 = 30_000;
const MAX_WAIT_TIMEOUT_MS: i64 = 3_600_000;
const ESCALATION_REJECTED: &str = "approval policy is Never; reject command — you cannot ask for \
     escalated permissions if the approval policy is Never";
const DEFAULT_MODE: &str = "request_user_input is unavailable in Default mode";
/// Codex's `clock.sleep` limit.
const MAX_SLEEP_DURATION_MS: u64 = 12 * 60 * 60 * 1000;
/// The namespace of Codex's multi-agent v1 tools, which the harness names without it.
const MULTI_AGENT_V1: &str = "multi_agent_v1";
/// Codex's v2 completion message limits (`session_prefix.rs`): the error's token budget, which
/// leaves room for the envelope within 1,000 tokens, and what the parent may do next.
const COMPLETION_ERROR_MAX_TOKENS: usize = 1_000 - 100;
const COMPLETION_ERROR_NEXT_ACTION: &str = "This agent's turn failed. If you still need this agent, use the available collaboration tools to give it another task.";
/// Codex's `apply_patch`, ported to Python so the whole patch applies in one workspace call.
const APPLY_PATCH: &str = include_str!("apply_patch.py");
const VIEW_IMAGE_UNSUPPORTED: &str =
    "view_image is not allowed because you do not support image inputs";
/// The most Codex's file system reads of one file (`MAX_READ_FILE_BYTES` in its exec server).
const MAX_READ_FILE_BYTES: u64 = 512 * 1024 * 1024;

/// Codex's `TruncationPolicy`: the model's budget for tool output.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Truncation {
    Bytes(usize),
    Tokens(usize),
}

impl Truncation {
    /// The model's policy from Codex's catalog entry; models outside it get Codex's fallback.
    pub(super) fn of(model: Option<&Value>) -> Self {
        model.map_or(Self::Bytes(10_000), |model| {
            Self::from_policy(&model["truncation_policy"])
        })
    }

    /// A catalog `truncation_policy`: `{"mode": "tokens" | "bytes", "limit": n}`.
    fn from_policy(policy: &Value) -> Self {
        let limit = policy["limit"].as_u64().unwrap_or(10_000) as usize;
        if policy["mode"] == "tokens" {
            Self::Tokens(limit)
        } else {
            Self::Bytes(limit)
        }
    }

    /// The catalog form [`Truncation::from_policy`] reads back.
    fn policy(self) -> Value {
        match self {
            Self::Bytes(bytes) => json!({ "mode": "bytes", "limit": bytes }),
            Self::Tokens(tokens) => json!({ "mode": "tokens", "limit": tokens }),
        }
    }

    fn byte_budget(self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes,
            Self::Tokens(tokens) => approx_bytes_for_tokens(tokens),
        }
    }

    fn token_budget(self) -> usize {
        match self {
            Self::Bytes(bytes) => approx_tokens_from_byte_count(bytes) as usize,
            Self::Tokens(tokens) => tokens,
        }
    }

    fn scaled(self, factor: f64) -> Self {
        match self {
            Self::Bytes(bytes) => Self::Bytes((bytes as f64 * factor).ceil() as usize),
            Self::Tokens(tokens) => Self::Tokens((tokens as f64 * factor).ceil() as usize),
        }
    }

    fn truncate(self, text: &str) -> String {
        match self {
            Self::Bytes(bytes) => truncate_middle_chars(text, bytes),
            Self::Tokens(tokens) => truncate_middle_with_token_budget(text, tokens).0,
        }
    }
}

/// The image input a model takes, from Codex's catalog entry.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Images {
    /// No image input: `view_image` refuses.
    Unsupported,
    /// Images at high detail only.
    High,
    /// Images at high detail, or at original detail when `view_image` asks for it.
    Original,
}

impl Images {
    /// The model's image input from Codex's catalog entry; models outside it get Codex's fallback,
    /// which takes images at high detail.
    pub(super) fn of(model: Option<&Value>) -> Self {
        let Some(model) = model else {
            return Self::High;
        };
        let modalities = model["input_modalities"].as_array();
        if modalities.is_some_and(|modalities| !modalities.contains(&json!("image"))) {
            return Self::Unsupported;
        }
        if model["supports_image_detail_original"] == true {
            Self::Original
        } else {
            Self::High
        }
    }
}

/// How HaaS answers one native call.
pub(super) enum Plan {
    /// Answered at once with this output.
    Done(String),
    Workspace {
        request: WorkspaceTool,
        context: Value,
    },
    Agent {
        request: AgentRequest,
        context: Value,
    },
    /// Answered at once with [`ACCEPTED`]; the call goes to the client, whose answer later
    /// reaches the model as a user message.
    Question,
    /// One of the thread's own tools.
    Thread,
    /// Codex's `clock.sleep`: the call stays open until `duration_ms` pass or new input arrives.
    Sleep { duration_ms: u64 },
}

/// How HaaS answers a call a script makes through `exec`.
pub(super) enum NestedPlan {
    Workspace {
        request: WorkspaceTool,
        context: Value,
    },
    /// One of the thread's own tools.
    Thread(ToolCall),
}

/// Codex's `UnifiedExecCodeModeResult`, in its field order.
#[derive(Serialize)]
struct ExecCodeModeResult<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    chunk_id: Option<&'a str>,
    wall_time_seconds: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<u64>,
    original_token_count: usize,
    output: String,
}

/// What an agent response means for its call.
pub(super) enum AgentStep {
    Output(String),
    /// The call needs another agent request, as `send_input` with `interrupt` does.
    Next {
        request: AgentRequest,
        context: Value,
    },
}

/// Where a session's tools act, how much tool output its model sees, the images it takes, and
/// Codex's subagent nicknames.
pub(super) struct Place<'a> {
    pub(super) directory: &'a str,
    pub(super) agent_names: &'a [String],
    pub(super) truncation: Truncation,
    pub(super) images: Images,
}

/// The subagents a session spawned, as its model knows them.
#[derive(Default)]
pub(super) struct Agents {
    agents: Vec<Agent>,
    /// The session's own multi-agent v2 path; `None` is Codex's root.
    path: Option<AgentPath>,
}

struct Agent {
    thread: ThreadId,
    nickname: String,
    /// Codex notifies the parent of the first final status after a spawn or a resume.
    watching: bool,
    /// The canonical path of a child spawned with the multi-agent v2 tools.
    path: Option<AgentPath>,
    /// A v2 child working on a task the session gave it, which `wait_agent` waits for.
    active: bool,
}

/// How a v2 `wait_agent` ended, which picks Codex's message.
pub(super) enum WaitOutcome {
    /// A child's mailbox message arrived.
    Activity,
    /// New input arrived for the turn.
    Steered,
    TimedOut,
}

/// Codex's `SpawnAgentResult` with its default `hide_spawn_agent_metadata`.
#[derive(Serialize)]
struct SpawnAgentResult<'a> {
    task_name: &'a str,
}

/// Codex's `ListedAgent`.
#[derive(Serialize)]
struct ListedAgent {
    agent_name: String,
    agent_status: Value,
}

/// Codex's `WaitAgentResult`.
#[derive(Serialize)]
struct WaitAgentResult {
    message: String,
    timed_out: bool,
}

impl Agents {
    /// Name the session as its parent named it: a v2 child's name is its agent path. Any other
    /// session is Codex's root.
    pub(super) fn set_path(&mut self, name: Option<&str>) {
        self.path = name.and_then(|name| AgentPath::try_from(name).ok());
    }

    fn own_path(&self) -> AgentPath {
        self.path.clone().unwrap_or_else(AgentPath::root)
    }

    /// The child a v2 `target` names, relative to this session or canonical.
    ///
    /// # Errors
    /// Codex's error for a target that isn't a valid path or names no live agent, or HaaS's for
    /// an agent that isn't one of this session's children.
    fn resolve(&self, target: &str) -> Result<ThreadId, String> {
        let own = self.own_path();
        let path = own.resolve(target)?;
        if let Some(agent) = self
            .agents
            .iter()
            .find(|agent| agent.path.as_ref() == Some(&path))
        {
            return Ok(agent.thread);
        }
        let parent = path.as_str().rsplit_once('/').map(|(parent, _)| parent);
        if parent == Some(own.as_str()) {
            return Err(format!("live agent path `{path}` not found"));
        }
        Err(format!(
            "agent `{path}` is not a child of `{own}`; HaaS lets an agent address only its own \
             children"
        ))
    }

    /// The v2 children working on a task.
    fn active(&self) -> Vec<ThreadId> {
        self.agents
            .iter()
            .filter(|agent| agent.active)
            .map(|agent| agent.thread)
            .collect()
    }

    fn find(&self, target: &str) -> Result<ThreadId, String> {
        let id: i64 = target
            .parse()
            .map_err(|error| format!("invalid agent id {target}: {error:?}"))?;
        self.agents
            .iter()
            .find(|agent| agent.thread.0 == id)
            .map(|agent| agent.thread)
            .ok_or_else(|| format!("agent with id {target} not found"))
    }

    /// A nickname no spawned agent has, chosen at random as Codex does.
    fn nickname(&self, names: &[String]) -> String {
        let free: Vec<&String> = names
            .iter()
            .filter(|name| !self.agents.iter().any(|agent| agent.nickname == **name))
            .collect();
        if free.is_empty() {
            return format!("Agent {}", self.agents.len() + 1);
        }
        let random = uuid::Uuid::new_v4().as_u128();
        free[(random % free.len() as u128) as usize].clone()
    }

    /// Record the answer to an agent request.
    pub(super) fn record(&mut self, name: &str, context: &Value, response: &AgentResponse) {
        match (name, response) {
            ("spawn_agent", AgentResponse::Spawned { thread }) => self.agents.push(Agent {
                thread: *thread,
                nickname: str_field(context, "nickname").to_owned(),
                watching: true,
                path: None,
                active: false,
            }),
            ("collaboration.spawn_agent", AgentResponse::Spawned { thread }) => {
                self.agents.push(Agent {
                    thread: *thread,
                    nickname: String::new(),
                    watching: false,
                    path: AgentPath::try_from(str_field(context, "path")).ok(),
                    active: true,
                });
            }
            ("collaboration.followup_task", AgentResponse::Interacted { .. }) => {
                let thread = context["thread"].as_i64().map(ThreadId);
                if let Some(agent) = self.agents.iter_mut().find(|a| Some(a.thread) == thread) {
                    agent.active = true;
                }
            }
            ("resume_agent", AgentResponse::Interacted { .. }) => {
                let thread = context["thread"].as_i64().map(ThreadId);
                if let Some(agent) = self.agents.iter_mut().find(|a| Some(a.thread) == thread) {
                    agent.watching = true;
                }
            }
            _ => {}
        }
    }

    /// What Codex adds to the history when a child's turn ends: for a v2 child, the mailbox
    /// message its final status sends (`format_inter_agent_completion_message`); for a v1 child,
    /// the user message for its first final status after a spawn or a resume.
    pub(super) fn notice(&mut self, state: &AgentState) -> Option<Value> {
        let own = self.own_path();
        if let Some(agent) = self
            .agents
            .iter_mut()
            .find(|agent| agent.thread == state.thread && agent.path.is_some())
        {
            agent.active = state.status == AgentStatus::Running;
            let child = agent.path.clone()?;
            return completion_message(&own, &child, &state.status);
        }
        if matches!(
            state.status,
            AgentStatus::Running | AgentStatus::Interrupted
        ) {
            return None;
        }
        let agent = self
            .agents
            .iter_mut()
            .find(|agent| agent.thread == state.thread && agent.watching)?;
        agent.watching = false;
        let body =
            json!({ "agent_path": state.thread.0.to_string(), "status": status(&state.status) });
        Some(user_message(&format!(
            "<subagent_notification>\n{body}\n</subagent_notification>"
        )))
    }
}

/// The name the harness plans a call by: the tool's name, prefixed by its namespace as in
/// `clock.sleep`. Multi-agent v1 tools keep their bare names.
pub(super) fn qualified(namespace: Option<&str>, name: &str) -> String {
    match namespace {
        Some(namespace) if namespace != MULTI_AGENT_V1 => format!("{namespace}.{name}"),
        _ => name.to_owned(),
    }
}

/// The stable answer to a native tool HaaS does not run.
pub(super) fn unsupported(name: &str) -> String {
    format!("{name} is not supported by HaaS")
}

/// How HaaS runs the native call `name` (see [`qualified`]). `arguments` is the function call's
/// JSON arguments, or a custom tool call's input; `thread_tool` says the thread defines a tool of
/// that name.
pub(super) fn plan(
    name: &str,
    arguments: &str,
    place: &Place,
    agents: &Agents,
    thread_tool: bool,
) -> Plan {
    let planned = match name {
        "exec_command" => exec_command(arguments, place),
        "write_stdin" => write_stdin(arguments, place),
        "apply_patch" => Ok(apply_patch(arguments, place)),
        "view_image" => view_image(arguments, place),
        "request_user_input" => Ok(Plan::Done(DEFAULT_MODE.into())),
        ASYNC_QUESTION => request_user_input_async(arguments),
        "spawn_agent" => spawn_agent(arguments, agents, place.agent_names),
        "send_input" => send_input(arguments, agents),
        "wait_agent" => wait_agent(arguments, agents),
        "close_agent" => close_agent(arguments, agents),
        "resume_agent" => resume_agent(arguments, agents),
        "clock.sleep" => sleep(arguments),
        "collaboration.spawn_agent" => spawn_agent_v2(arguments, agents),
        "collaboration.send_message" => message_v2(arguments, agents, false),
        "collaboration.followup_task" => message_v2(arguments, agents, true),
        "collaboration.interrupt_agent" => interrupt_agent_v2(arguments, agents),
        "collaboration.list_agents" => list_agents_v2(arguments, agents),
        "collaboration.wait_agent" => wait_agent_v2(arguments, agents),
        _ if thread_tool => Ok(Plan::Thread),
        _ => Ok(Plan::Done(unsupported(name))),
    };
    planned.unwrap_or_else(Plan::Done)
}

/// How HaaS runs a call a script made through `exec`. `input` is the script's argument.
///
/// # Errors
/// Returns the error text the script's promise rejects with: invalid arguments, as Codex reports
/// them, or a tool HaaS does not run.
pub(super) fn plan_nested(
    tool: &NestedTool,
    input: Option<&Value>,
    place: &Place,
    thread_tool: bool,
) -> Result<NestedPlan, String> {
    let name = qualified(tool.namespace.as_deref(), &tool.tool);
    let arguments = match tool.kind {
        CodeModeToolKind::Function => match input {
            None => "{}".to_owned(),
            Some(Value::Object(map)) => Value::Object(map.clone()).to_string(),
            Some(_) => return Err(format!("tool `{name}` expects a JSON object for arguments")),
        },
        CodeModeToolKind::Freeform => match input {
            Some(Value::String(input)) => input.clone(),
            _ => return Err(format!("tool `{name}` expects a string input")),
        },
    };
    let plan = match name.as_str() {
        "exec_command" => exec_command(&arguments, place)?,
        "write_stdin" => write_stdin(&arguments, place)?,
        "apply_patch" => apply_patch(&arguments, place),
        "view_image" => view_image(&arguments, place)?,
        "clock.curr_time" => {
            return Ok(NestedPlan::Workspace {
                request: WorkspaceTool::Clock,
                context: Value::Null,
            });
        }
        _ if thread_tool => {
            return Ok(NestedPlan::Thread(ToolCall {
                name: tool.tool.clone(),
                arguments: serde_json::from_str(&arguments).unwrap_or(Value::Null),
            }));
        }
        _ => return Err(unsupported(&name)),
    };
    match plan {
        Plan::Workspace { request, context } => Ok(NestedPlan::Workspace { request, context }),
        Plan::Done(output) => Err(output),
        _ => Err(unsupported(&name)),
    }
}

/// The JSON text a script's `clock.curr_time` call resolves with, given the workspace's clock.
pub(super) fn current_time(time: DateTime<Utc>) -> String {
    let time = time.format("%Y-%m-%d %H:%M:%S UTC");
    json!({ "current_time": time.to_string() }).to_string()
}

/// The JSON text a script's workspace call resolves with.
///
/// # Errors
/// Returns the error text the script's promise rejects with.
pub(super) fn finish_nested_workspace(
    name: &str,
    context: &Value,
    result: Result<CommandResult, String>,
) -> Result<String, String> {
    assert_ne!(
        name, "view_image",
        "A view_image answer is a file or a refusal"
    );
    let result = result.map_err(|error| format!("{name} failed: {error}"))?;
    if name == "apply_patch" {
        let answer = serde_json::from_str::<Value>(&result.output)
            .map_err(|_| format!("apply_patch failed: {}", result.output))?;
        if let Some(rejection) = rejection(&answer) {
            return Err(rejection);
        }
        return Ok(Value::String(patch_output(context, &result)).to_string());
    }
    let (text, omitted, total) = collect_output(result.output.as_bytes());
    let original_token_count = approx_tokens_from_byte_count(total) as usize;
    let output = match context["max_output_tokens"].as_u64() {
        Some(tokens) => truncated_output(
            &text,
            Truncation::Tokens(tokens as usize),
            omitted,
            original_token_count,
        ),
        None => text,
    };
    let chunk_id = str_field(context, "chunk_id");
    let result = ExecCodeModeResult {
        chunk_id: (!chunk_id.is_empty()).then_some(chunk_id),
        wall_time_seconds: result.wall_time_ms as f64 / 1000.0,
        exit_code: result.exit_code,
        session_id: result.session_id,
        original_token_count,
        output,
    };
    Ok(serde_json::to_string(&result).expect("exec results serialize"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SleepArgs {
    duration_ms: u64,
}

fn sleep(arguments: &str) -> Result<Plan, String> {
    let args: SleepArgs = parse(arguments)?;
    if !(1..=MAX_SLEEP_DURATION_MS).contains(&args.duration_ms) {
        return Err(format!(
            "duration_ms must be between 1 and {MAX_SLEEP_DURATION_MS}"
        ));
    }
    Ok(Plan::Sleep {
        duration_ms: args.duration_ms,
    })
}

/// When an open `clock.sleep` call requested at `at` ends, if its arguments are valid.
pub(super) fn sleep_deadline(arguments: &str, at: u64) -> Option<u64> {
    match sleep(arguments) {
        Ok(Plan::Sleep { duration_ms }) => Some(at.saturating_add(duration_ms)),
        _ => None,
    }
}

/// Codex's `clock.sleep` output after sleeping from `at` to `now`.
pub(super) fn sleep_output(at: u64, now: u64, interrupted: bool) -> String {
    let message = if interrupted {
        "Sleep interrupted by new input."
    } else {
        "Sleep completed."
    };
    let seconds = now.saturating_sub(at) as f64 / 1000.0;
    format!("Wall time: {seconds:.4} seconds\n{message}")
}

/// The output of a workspace call's native tool.
pub(super) fn finish_workspace(
    name: &str,
    context: &Value,
    result: Result<CommandResult, String>,
) -> String {
    assert_ne!(
        name, "view_image",
        "A view_image answer is a file or a refusal"
    );
    let result = match result {
        Ok(result) => result,
        Err(error) => return format!("{name} failed: {error}"),
    };
    if name == "apply_patch" {
        return patch_output(context, &result);
    }
    exec_output(context, &result)
}

#[derive(Deserialize)]
struct ViewImageArgs {
    path: String,
    detail: Option<String>,
}

/// Reads the image into the file store. HaaS prepares the image as Codex prepares every image it
/// adds to the history, so the model sees what Codex would show it.
fn view_image(arguments: &str, place: &Place) -> Result<Plan, String> {
    if place.images == Images::Unsupported {
        return Err(VIEW_IMAGE_UNSUPPORTED.into());
    }
    let args: ViewImageArgs = parse(arguments)?;
    let original = match args.detail.as_deref() {
        None | Some("high") => false,
        Some("original") => true,
        Some(detail) => {
            return Err(format!(
                "view_image.detail only supports `high` or `original`; omit `detail` for default \
                 high resized behavior, got `{detail}`"
            ));
        }
    };
    let detail = if original && place.images == Images::Original {
        "original"
    } else {
        "high"
    };
    let path = absolute(place.directory, &args.path);
    Ok(Plan::Workspace {
        request: WorkspaceTool::ReadFile { path: path.clone() },
        context: json!({ "path": path, "detail": detail }),
    })
}

/// How a `view_image` call's image is prepared: within Codex's limits for its detail.
pub(super) fn image_mode(context: &Value) -> PromptImageMode {
    if context["detail"] == "original" {
        PromptImageMode::ORIGINAL_DETAIL
    } else {
        PromptImageMode::HIGH_DETAIL
    }
}

/// A direct `view_image` call's output: the one `input_image` item Codex answers with, or the
/// error the model sees.
pub(super) fn view_image_output(
    context: &Value,
    image: Result<Image, &'static str>,
) -> Result<Value, String> {
    let image = image.map_err(str::to_owned)?;
    Ok(json!([{ "type": "input_image", "image_url": image.url, "detail": context["detail"] }]))
}

/// The JSON a script's `view_image` call resolves with (Codex's `code_mode_result`).
///
/// # Errors
/// Returns the error text the script's promise rejects with.
pub(super) fn view_image_result(
    context: &Value,
    image: Result<Image, &'static str>,
) -> Result<String, String> {
    let image = image.map_err(str::to_owned)?;
    Ok(json!({ "image_url": image.url, "detail": context["detail"] }).to_string())
}

/// What the model sees for a `view_image` path the workspace refused, worded as Codex words it:
/// a path it can't find is "locate", one that isn't a regular file says so, and a file it can't
/// open is "read", each with the OS error as Rust prints it.
pub(super) fn refused_image(context: &Value, refused: FileError) -> String {
    let path = str_field(context, "path");
    let (step, errno) = match refused {
        FileError::IsDirectory | FileError::NotRegularFile => {
            return format!("image path `{path}` is not a file");
        }
        FileError::Missing => ("locate", Errno::NOENT),
        FileError::NotDirectory => ("locate", Errno::NOTDIR),
        FileError::SymlinkLoop => ("locate", Errno::LOOP),
        FileError::NameTooLong => ("locate", Errno::NAMETOOLONG),
        FileError::SearchDenied => ("locate", Errno::ACCESS),
        FileError::PermissionDenied => ("read", Errno::ACCESS),
        FileError::NotPermitted => ("read", Errno::PERM),
        FileError::NoSpace | FileError::ReadOnly => {
            panic!("A read is never refused for a full or read-only disk")
        }
    };
    let error = io::Error::from_raw_os_error(errno.raw_os_error());

    format!("unable to {step} image at `{path}`: {error}")
}

/// Codex's error for a `view_image` file of `size` bytes, if that is over the most its file
/// system reads.
pub(super) fn oversized_image(context: &Value, size: u64) -> Option<String> {
    let path = str_field(context, "path");
    (size > MAX_READ_FILE_BYTES).then(|| {
        format!(
            "unable to read image at `{path}`: file is too large to read: limit is \
             {MAX_READ_FILE_BYTES} bytes"
        )
    })
}

/// Runs the patch in the workspace. `arguments` is the custom call's input, or the function form's
/// JSON arguments with the patch as `input`.
fn apply_patch(arguments: &str, place: &Place) -> Plan {
    let patch = serde_json::from_str::<Value>(arguments)
        .ok()
        .and_then(|arguments| arguments["input"].as_str().map(str::to_owned))
        .unwrap_or_else(|| arguments.to_owned());
    Plan::Workspace {
        request: WorkspaceTool::Shell(ShellRequest {
            argv: ["python3", "-c", APPLY_PATCH].map(str::to_owned).to_vec(),
            workdir: place.directory.to_owned(),
            stdin: Some(json!({ "patch": patch, "cwd": place.directory }).to_string()),
            tty: false,
            yield_time_ms: None,
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        }),
        context: json!({ "truncation_policy": place.truncation.policy() }),
    }
}

/// The rejection `apply_patch.py` answered, if it rejected the patch, ending in its OS error as
/// Rust words it on this host, where the guest's C library words it differently.
fn rejection(answer: &Value) -> Option<String> {
    let error = answer["error"].as_str()?;

    Some(match answer["os_error"].as_i64() {
        Some(code) => format!("{error}: {}", io::Error::from_raw_os_error(code as i32)),
        None => error.to_owned(),
    })
}

/// Codex's output for an `apply_patch` call: the rejection, or `format_exec_output_for_model` of
/// the applied patch's report.
fn patch_output(context: &Value, result: &CommandResult) -> String {
    let Ok(answer) = serde_json::from_str::<Value>(&result.output) else {
        return format!("apply_patch failed: {}", result.output);
    };
    if let Some(rejection) = rejection(&answer) {
        return rejection;
    }
    let content = str_field(&answer, "output");
    let truncated = Truncation::from_policy(&context["truncation_policy"]).truncate(content);
    let seconds = answer["duration_ms"].as_f64().unwrap_or_default() as f32 / 1000.0;
    let mut sections = vec![
        format!("Exit code: {}", answer["exit_code"]),
        format!("Wall time: {} seconds", (seconds * 10.0).round() / 10.0),
    ];
    let total_lines = content.lines().count();
    if total_lines != truncated.lines().count() {
        sections.push(format!("Total output lines: {total_lines}"));
    }
    sections.push("Output:".into());
    sections.push(truncated);
    sections.join("\n")
}

/// The output, or the next request, of an agent call from the harness manager's answer.
pub(super) fn finish_agent(name: &str, context: &Value, response: AgentResponse) -> AgentStep {
    let output = match (name, response) {
        ("spawn_agent", AgentResponse::Spawned { thread }) => {
            json!({ "agent_id": thread.0.to_string(), "nickname": context["nickname"] })
        }
        ("send_input", AgentResponse::Interacted { .. }) if !context["then"].is_null() => {
            let request = serde_json::from_value(context["then"].clone())
                .expect("the harness wrote this request");
            return AgentStep::Next {
                request,
                context: json!({}),
            };
        }
        ("send_input", AgentResponse::Interacted { message, .. }) => {
            json!({ "submission_id": message.map(|id| id.0.to_string()).unwrap_or_default() })
        }
        ("wait_agent", AgentResponse::Waited { updates, timed_out }) => {
            let mut statuses = serde_json::Map::new();
            for update in updates {
                let target = context["targets"][update.thread.0.to_string()]
                    .as_str()
                    .map_or(update.thread.0.to_string(), str::to_owned);
                statuses.insert(target, status(&update.status));
            }
            json!({ "status": statuses, "timed_out": timed_out })
        }
        ("close_agent", AgentResponse::Interacted { previous, .. }) => {
            json!({ "previous_status": status(&previous) })
        }
        ("resume_agent", AgentResponse::Interacted { previous, .. }) => {
            json!({ "status": status(&previous) })
        }
        ("collaboration.spawn_agent", AgentResponse::Spawned { .. }) => {
            let result = SpawnAgentResult {
                task_name: str_field(context, "path"),
            };
            return AgentStep::Output(serde_json::to_string(&result).expect("results serialize"));
        }
        (
            "collaboration.send_message" | "collaboration.followup_task",
            AgentResponse::Interacted { .. },
        ) => return AgentStep::Output(String::new()),
        ("collaboration.interrupt_agent", AgentResponse::Interacted { previous, .. }) => {
            json!({ "previous_status": status(&previous) })
        }
        ("collaboration.list_agents", AgentResponse::Listed { agents }) => {
            return AgentStep::Output(listed(context, agents));
        }
        ("collaboration.wait_agent", AgentResponse::Waited { timed_out, .. }) => {
            let outcome = if timed_out {
                WaitOutcome::TimedOut
            } else {
                WaitOutcome::Activity
            };
            return AgentStep::Output(wait_result(context, outcome));
        }
        (name, response) => {
            return AgentStep::Output(format!(
                "{name} received an unexpected answer: {response:?}"
            ));
        }
    };
    AgentStep::Output(output.to_string())
}

/// Codex's mailbox message for a v2 child's final status, as the parent's history holds it
/// (`InterAgentCommunication::to_model_input_item`); none while the child still works.
fn completion_message(
    parent: &AgentPath,
    child: &AgentPath,
    status: &AgentStatus,
) -> Option<Value> {
    let payload = match status {
        AgentStatus::Completed(Some(message)) => message.clone(),
        AgentStatus::Completed(None) => String::new(),
        AgentStatus::Errored(error) => {
            let error = truncate_text(error, TruncationPolicy::Tokens(COMPLETION_ERROR_MAX_TOKENS));
            format!("Agent errored: {error}\n\n{COMPLETION_ERROR_NEXT_ACTION}")
        }
        AgentStatus::Closed => "Agent shut down.".to_owned(),
        AgentStatus::Running | AgentStatus::Interrupted => return None,
    };
    let text = format!(
        "Message Type: FINAL_ANSWER\nTask name: {parent}\nSender: {child}\nPayload:\n{payload}"
    );
    Some(json!({
        "type": "agent_message",
        "author": child.as_str(),
        "recipient": parent.as_str(),
        "content": [{ "type": "input_text", "text": text }],
    }))
}

/// Codex's `list_agents` output from the caller's children: each named by its agent path, or
/// its thread ID without one, sorted by path, and kept when under the planned prefix.
fn listed(context: &Value, agents: Vec<AgentState>) -> String {
    let prefix = context["prefix"]
        .as_str()
        .and_then(|prefix| AgentPath::try_from(prefix).ok());
    let mut agents: Vec<(Option<AgentPath>, AgentState)> = agents
        .into_iter()
        .map(|state| {
            let path = state
                .name
                .as_deref()
                .and_then(|name| AgentPath::try_from(name).ok());
            (path, state)
        })
        .filter(|(path, _)| {
            prefix.as_ref().is_none_or(|prefix| {
                prefix.is_root()
                    || path.as_ref().is_some_and(|path| {
                        path == prefix
                            || path
                                .as_str()
                                .strip_prefix(prefix.as_str())
                                .is_some_and(|suffix| suffix.starts_with('/'))
                    })
            })
        })
        .collect();
    agents.sort_by(|(left, left_state), (right, right_state)| {
        let name = |path: &Option<AgentPath>| path.as_ref().map(|path| path.to_string());
        name(left)
            .unwrap_or_default()
            .cmp(&name(right).unwrap_or_default())
            .then_with(|| {
                left_state
                    .thread
                    .0
                    .to_string()
                    .cmp(&right_state.thread.0.to_string())
            })
    });
    let agents: Vec<ListedAgent> = agents
        .into_iter()
        .map(|(path, state)| ListedAgent {
            agent_name: path.map_or_else(|| state.thread.0.to_string(), |path| path.to_string()),
            agent_status: status(&state.status),
        })
        .collect();
    json!({ "agents": agents }).to_string()
}

/// Codex's `wait_agent` output, with the note when the requested timeout was raised to the
/// minimum.
pub(super) fn wait_result(context: &Value, outcome: WaitOutcome) -> String {
    let message = match outcome {
        WaitOutcome::Activity => "Wait completed.",
        WaitOutcome::Steered => "Wait interrupted by new input.",
        WaitOutcome::TimedOut => "Wait timed out.",
    };
    let timeout = context["timeout_ms"].as_i64().unwrap_or_default();
    let message = match context["requested_ms"].as_i64() {
        Some(requested) if requested < timeout => format!(
            "{message}\n\nRequested timeout of {requested}ms was clamped to the minimum of {timeout}ms."
        ),
        _ => message.to_owned(),
    };
    let result = WaitAgentResult {
        message,
        timed_out: matches!(outcome, WaitOutcome::TimedOut),
    };
    serde_json::to_string(&result).expect("results serialize")
}

/// Codex's `message_content`.
fn message_content(message: String) -> Result<String, String> {
    if message.trim().is_empty() {
        return Err("Empty message can't be sent to an agent".into());
    }
    Ok(message)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SpawnAgentV2Args {
    message: String,
    task_name: String,
    agent_type: Option<String>,
    model: Option<String>,
    reasoning_effort: Option<ReasoningEffort>,
    fork_turns: Option<String>,
    fork_context: Option<bool>,
}

fn spawn_agent_v2(arguments: &str, agents: &Agents) -> Result<Plan, String> {
    let args: SpawnAgentV2Args = parse(arguments)?;
    if args.fork_context.is_some() {
        return Err("fork_context is not supported in MultiAgentV2; use fork_turns instead".into());
    }
    let fork_turns = args
        .fork_turns
        .as_deref()
        .map(str::trim)
        .filter(|fork_turns| !fork_turns.is_empty())
        .unwrap_or("all");
    let fork = if fork_turns.eq_ignore_ascii_case("none") {
        Fork::None
    } else if fork_turns.eq_ignore_ascii_case("all") {
        Fork::All
    } else {
        let invalid = "fork_turns must be `none`, `all`, or a positive integer string";
        let turns = fork_turns
            .parse::<usize>()
            .map_err(|_| invalid.to_owned())?;
        if turns == 0 {
            return Err(invalid.into());
        }
        return Err(unsupported(
            "collaboration.spawn_agent with a fork_turns count",
        ));
    };
    let prompt = message_content(args.message)?;
    let agent_type = args
        .agent_type
        .map(|role| role.trim().to_owned())
        .filter(|role| !role.is_empty());
    let path = agents.own_path().join(&args.task_name)?;
    if agents
        .agents
        .iter()
        .any(|agent| agent.path.as_ref() == Some(&path))
    {
        return Err(format!("agent path `{path}` already exists"));
    }
    Ok(Plan::Agent {
        request: AgentRequest::Spawn(AgentSpawn {
            prompt,
            name: Some(path.to_string()),
            agent_type,
            fork,
            model: args.model,
            reasoning_effort: args
                .reasoning_effort
                .map(|effort| effort.as_str().to_owned()),
        }),
        context: json!({ "path": path.as_str() }),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageV2Args {
    target: String,
    message: String,
}

/// `send_message`, or `followup_task` when `start_turn`.
fn message_v2(arguments: &str, agents: &Agents, start_turn: bool) -> Result<Plan, String> {
    let args: MessageV2Args = parse(arguments)?;
    let text = message_content(args.message)?;
    let thread = agents.resolve(&args.target)?;
    Ok(Plan::Agent {
        request: AgentRequest::Interact {
            thread,
            input: AgentInput::Message { text, start_turn },
        },
        context: json!({ "thread": thread.0 }),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InterruptAgentV2Args {
    target: String,
}

fn interrupt_agent_v2(arguments: &str, agents: &Agents) -> Result<Plan, String> {
    let args: InterruptAgentV2Args = parse(arguments)?;
    let thread = agents.resolve(&args.target)?;
    Ok(Plan::Agent {
        request: AgentRequest::Interact {
            thread,
            input: AgentInput::Interrupt,
        },
        context: json!({}),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListAgentsV2Args {
    path_prefix: Option<String>,
}

fn list_agents_v2(arguments: &str, agents: &Agents) -> Result<Plan, String> {
    let args: ListAgentsV2Args = parse(arguments)?;
    let prefix = args
        .path_prefix
        .as_deref()
        .map(|prefix| agents.own_path().resolve(prefix))
        .transpose()?;
    Ok(Plan::Agent {
        request: AgentRequest::List,
        context: json!({ "prefix": prefix.map(|prefix| prefix.to_string()) }),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WaitAgentV2Args {
    timeout_ms: Option<i64>,
}

fn wait_agent_v2(arguments: &str, agents: &Agents) -> Result<Plan, String> {
    let args: WaitAgentV2Args = parse(arguments)?;
    let timeout_ms = match args.timeout_ms {
        Some(ms) if ms > MAX_WAIT_TIMEOUT_MS => {
            return Err(format!("timeout_ms must be at most {MAX_WAIT_TIMEOUT_MS}"));
        }
        Some(ms) => ms.max(MIN_WAIT_TIMEOUT_MS),
        None => DEFAULT_WAIT_TIMEOUT_MS,
    };
    Ok(Plan::Agent {
        request: AgentRequest::Wait {
            threads: agents.active(),
            timeout_ms: Some(timeout_ms as u64),
        },
        context: json!({ "requested_ms": args.timeout_ms, "timeout_ms": timeout_ms }),
    })
}

/// A user message item as Codex records it.
pub(super) fn user_message(text: &str) -> Value {
    json!({ "type": "message", "role": "user", "content": [{ "type": "input_text", "text": text }] })
}

fn parse<T: for<'de> Deserialize<'de>>(arguments: &str) -> Result<T, String> {
    serde_json::from_str(arguments)
        .map_err(|error| format!("failed to parse function arguments: {error}"))
}

#[derive(Deserialize)]
struct ExecCommandArgs {
    cmd: String,
    #[serde(default)]
    workdir: Option<String>,
    #[serde(default)]
    shell: Option<String>,
    #[serde(default)]
    login: Option<bool>,
    #[serde(default)]
    tty: bool,
    #[serde(default = "default_exec_yield_time_ms")]
    yield_time_ms: u64,
    #[serde(default)]
    max_output_tokens: Option<usize>,
    #[serde(default)]
    sandbox_permissions: Option<SandboxPermissions>,
    #[serde(default)]
    justification: Option<String>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum SandboxPermissions {
    UseDefault,
    RequireEscalated,
    WithAdditionalPermissions,
}

fn default_exec_yield_time_ms() -> u64 {
    10_000
}

fn exec_command(arguments: &str, place: &Place) -> Result<Plan, String> {
    let args: ExecCommandArgs = parse(arguments)?;
    if args.justification.is_some() && args.sandbox_permissions.is_none() {
        return Err(
            "`justification` requires an explicit `sandbox_permissions`; use \
                    `sandbox_permissions: \"require_escalated\"` for unsandboxed execution, or \
                    omit `justification`."
                .into(),
        );
    }
    // Under the harness's `never` approval policy, any request to leave the sandbox is refused.
    if args
        .sandbox_permissions
        .is_some_and(|permissions| permissions != SandboxPermissions::UseDefault)
    {
        return Err(ESCALATION_REJECTED.into());
    }
    let workdir = args.workdir.as_deref().map_or_else(
        || place.directory.to_owned(),
        |dir| absolute(place.directory, dir),
    );
    let shell = args.shell.unwrap_or_else(|| SHELL.to_owned());
    let flag = if args.login.unwrap_or(true) {
        "-lc"
    } else {
        "-c"
    };
    let yield_time_ms = args
        .yield_time_ms
        .clamp(MIN_YIELD_TIME_MS, MAX_YIELD_TIME_MS);
    Ok(Plan::Workspace {
        request: WorkspaceTool::Shell(ShellRequest {
            argv: vec![shell, flag.into(), args.cmd],
            workdir,
            stdin: None,
            tty: args.tty,
            yield_time_ms: Some(yield_time_ms),
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        }),
        context: exec_context(args.max_output_tokens, place),
    })
}

#[derive(Deserialize)]
struct WriteStdinArgs {
    session_id: i32,
    #[serde(default)]
    chars: String,
    #[serde(default = "default_write_stdin_yield_time_ms")]
    yield_time_ms: u64,
    #[serde(default)]
    max_output_tokens: Option<usize>,
}

fn default_write_stdin_yield_time_ms() -> u64 {
    250
}

fn write_stdin(arguments: &str, place: &Place) -> Result<Plan, String> {
    let args: WriteStdinArgs = parse(arguments)?;
    let yield_time_ms = args.yield_time_ms.max(MIN_YIELD_TIME_MS);
    let yield_time_ms = if args.chars.is_empty() {
        yield_time_ms.clamp(MIN_EMPTY_YIELD_TIME_MS, MAX_WRITE_STDIN_YIELD_TIME_MS)
    } else {
        yield_time_ms.min(MAX_YIELD_TIME_MS)
    };
    let Ok(session_id) = u64::try_from(args.session_id) else {
        return Err(format!(
            "write_stdin failed: Unknown process id {}",
            args.session_id
        ));
    };
    Ok(Plan::Workspace {
        request: WorkspaceTool::WriteStdin(WriteStdinRequest {
            session_id,
            chars: args.chars,
            yield_time_ms,
        }),
        context: exec_context(args.max_output_tokens, place),
    })
}

/// What formatting a command's output needs: the chunk ID Codex would have drawn at random,
/// kept so a replay formats the same text.
fn exec_context(max_output_tokens: Option<usize>, place: &Place) -> Value {
    let chunk_id: String = uuid::Uuid::new_v4().simple().to_string()[..6].to_owned();
    json!({
        "chunk_id": chunk_id,
        "max_output_tokens": max_output_tokens,
        "truncation_policy": place.truncation.policy(),
    })
}

/// Codex's `ExecCommandToolOutput::response_text` for a command's output.
fn exec_output(context: &Value, result: &CommandResult) -> String {
    let truncation = Truncation::from_policy(&context["truncation_policy"]);
    let (text, omitted, total) = collect_output(result.output.as_bytes());
    let original_token_count = approx_tokens_from_byte_count(total) as usize;

    let mut sections = Vec::new();
    let chunk_id = str_field(context, "chunk_id");
    if !chunk_id.is_empty() {
        sections.push(format!("Chunk ID: {chunk_id}"));
    }
    let wall_time = result.wall_time_ms as f64 / 1000.0;
    sections.push(format!("Wall time: {wall_time:.4} seconds"));
    if let Some(code) = result.exit_code {
        sections.push(format!("Process exited with code {code}"));
    }
    if let Some(session_id) = result.session_id {
        sections.push(format!("Process running with session ID {session_id}"));
    }
    sections.push(format!("Original token count: {original_token_count}"));
    sections.push("Output:".into());
    let header = sections.join("\n");

    let output_budget = truncation
        .scaled(1.2)
        .byte_budget()
        .saturating_sub(header.len() + 1);
    let requested = Truncation::Tokens(
        context["max_output_tokens"]
            .as_u64()
            .map_or(DEFAULT_MAX_OUTPUT_TOKENS, |tokens| tokens as usize),
    );
    let mut policy = if requested.byte_budget() < truncation.byte_budget() {
        requested
    } else {
        truncation
    };
    let truncated =
        |policy: Truncation| truncated_output(&text, policy, omitted, original_token_count);
    let mut output = truncated(policy);
    while output.len() > output_budget && policy.byte_budget() > 0 {
        let excess = output.len() - output_budget;
        policy = match policy {
            Truncation::Bytes(bytes) => Truncation::Bytes(bytes.saturating_sub(excess)),
            Truncation::Tokens(tokens) => {
                Truncation::Tokens(tokens.saturating_sub(Truncation::Bytes(excess).token_budget()))
            }
        };
        output = truncated(policy);
    }
    format!("{header}\n{output}")
}

/// The output Codex keeps of a command's `bytes`: at most [`OUTPUT_MAX_BYTES`], with a marker for
/// the omitted middle. Returns the text, the omitted byte count and the original size.
fn collect_output(bytes: &[u8]) -> (String, Option<usize>, usize) {
    let total = bytes.len();
    let (collected, omitted) = if total > OUTPUT_MAX_BYTES {
        let head = OUTPUT_MAX_BYTES / 2;
        let omitted = total - OUTPUT_MAX_BYTES;
        let mut collected = bytes[..head].to_vec();
        collected.push(b'\n');
        collected.extend(omission_marker(omitted).as_bytes());
        collected.push(b'\n');
        collected.extend(&bytes[total - (OUTPUT_MAX_BYTES - head)..]);
        (collected, Some(omitted))
    } else {
        (bytes.to_vec(), None)
    };
    (
        String::from_utf8_lossy(&collected).into_owned(),
        omitted,
        total,
    )
}

fn truncated_output(
    text: &str,
    policy: Truncation,
    omitted: Option<usize>,
    original_token_count: usize,
) -> String {
    let Some(omitted) = omitted else {
        if text.len() <= policy.byte_budget() {
            return text.to_owned();
        }
        return format!(
            "Warning: truncated output (original token count: {})\nTotal output lines: {}\n\n{}",
            approx_token_count(text),
            text.lines().count(),
            policy.truncate(text)
        );
    };
    let marker = omission_marker(omitted);
    if text.len() <= policy.byte_budget() {
        return if text.contains(&marker) {
            text.to_owned()
        } else {
            format!("{marker}\n{text}")
        };
    }
    let truncated = policy.truncate(text);
    let notice = if truncated.contains(&marker) {
        String::new()
    } else {
        format!("{marker}\n")
    };
    format!(
        "Warning: truncated output (original token count: {original_token_count})\n{notice}\n{truncated}"
    )
}

fn omission_marker(omitted: usize) -> String {
    format!("... {omitted} bytes omitted ...")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestUserInputAsyncArgs {
    questions: Vec<AsyncQuestion>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AsyncQuestion {
    title: String,
    #[serde(default)]
    options: Option<Vec<String>>,
}

fn request_user_input_async(arguments: &str) -> Result<Plan, String> {
    let args: RequestUserInputAsyncArgs = parse(arguments)?;
    if args.questions.is_empty() {
        return Err("questions must not be empty".into());
    }
    for question in &args.questions {
        if question.title.trim().is_empty() {
            return Err("question titles must not be empty".into());
        }
        if let Some(options) = &question.options
            && (options.is_empty() || options.iter().any(|option| option.trim().is_empty()))
        {
            return Err("options must contain at least one non-empty answer".into());
        }
    }
    Ok(Plan::Question)
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum UserInput {
    Text {
        text: String,
    },
    #[serde(other)]
    Other,
}

/// Codex's `parse_collab_input`: a message or input items, as the child's first prompt.
fn collab_input(message: Option<String>, items: Option<Vec<UserInput>>) -> Result<String, String> {
    match (message, items) {
        (Some(_), Some(_)) => Err("Provide either message or items, but not both".into()),
        (None, None) => Err("Provide one of: message or items".into()),
        (Some(message), None) if message.trim().is_empty() => {
            Err("Empty message can't be sent to an agent".into())
        }
        (Some(message), None) => Ok(message),
        (None, Some(items)) if items.is_empty() => Err("Items can't be empty".into()),
        (None, Some(items)) => Ok(items
            .into_iter()
            .filter_map(|item| match item {
                UserInput::Text { text } => Some(text),
                UserInput::Other => None,
            })
            .collect::<Vec<_>>()
            .join("\n")),
    }
}

#[derive(Deserialize)]
struct SpawnAgentArgs {
    message: Option<String>,
    items: Option<Vec<UserInput>>,
    agent_type: Option<String>,
    model: Option<String>,
    reasoning_effort: Option<String>,
    #[serde(default)]
    fork_context: bool,
}

fn spawn_agent(arguments: &str, agents: &Agents, names: &[String]) -> Result<Plan, String> {
    let args: SpawnAgentArgs = parse(arguments)?;
    let prompt = collab_input(args.message, args.items)?;
    let agent = args
        .agent_type
        .map(|role| role.trim().to_owned())
        .filter(|role| !role.is_empty());
    let nickname = agents.nickname(names);
    Ok(Plan::Agent {
        request: AgentRequest::Spawn(AgentSpawn {
            prompt,
            name: Some(nickname.clone()),
            agent_type: agent,
            fork: if args.fork_context {
                Fork::All
            } else {
                Fork::None
            },
            model: args.model,
            reasoning_effort: args.reasoning_effort,
        }),
        context: json!({ "nickname": nickname }),
    })
}

#[derive(Deserialize)]
struct SendInputArgs {
    target: String,
    message: Option<String>,
    items: Option<Vec<UserInput>>,
    #[serde(default)]
    interrupt: bool,
}

fn send_input(arguments: &str, agents: &Agents) -> Result<Plan, String> {
    let args: SendInputArgs = parse(arguments)?;
    let thread = agents.find(&args.target)?;
    let text = collab_input(args.message, args.items)?;
    let message = AgentRequest::Interact {
        thread,
        input: AgentInput::Message {
            text,
            start_turn: true,
        },
    };
    if !args.interrupt {
        return Ok(Plan::Agent {
            request: message,
            context: json!({}),
        });
    }
    Ok(Plan::Agent {
        request: AgentRequest::Interact {
            thread,
            input: AgentInput::Interrupt,
        },
        context: json!({ "then": message }),
    })
}

#[derive(Deserialize)]
struct WaitArgs {
    #[serde(default)]
    targets: Vec<String>,
    timeout_ms: Option<i64>,
}

fn wait_agent(arguments: &str, agents: &Agents) -> Result<Plan, String> {
    let args: WaitArgs = parse(arguments)?;
    if args.targets.is_empty() {
        return Err("agent ids must be non-empty".into());
    }
    let mut threads = Vec::new();
    let mut targets = serde_json::Map::new();
    let mut missing = serde_json::Map::new();
    for target in &args.targets {
        match agents.find(target) {
            Ok(thread) => {
                threads.push(thread);
                targets.insert(thread.0.to_string(), json!(target));
            }
            Err(error) if error.starts_with("invalid") => return Err(error),
            // Codex answers at once when a target has no thread.
            Err(_) => {
                missing.insert(target.clone(), json!("not_found"));
            }
        }
    }
    if !missing.is_empty() {
        return Ok(Plan::Done(
            json!({ "status": missing, "timed_out": false }).to_string(),
        ));
    }
    let timeout_ms = args.timeout_ms.unwrap_or(DEFAULT_WAIT_TIMEOUT_MS);
    if timeout_ms <= 0 {
        return Err("timeout_ms must be greater than zero".into());
    }
    let timeout_ms = timeout_ms.clamp(MIN_WAIT_TIMEOUT_MS, MAX_WAIT_TIMEOUT_MS) as u64;
    Ok(Plan::Agent {
        request: AgentRequest::Wait {
            threads,
            timeout_ms: Some(timeout_ms),
        },
        context: json!({ "targets": targets }),
    })
}

#[derive(Deserialize)]
struct CloseAgentArgs {
    target: String,
}

fn close_agent(arguments: &str, agents: &Agents) -> Result<Plan, String> {
    let args: CloseAgentArgs = parse(arguments)?;
    let thread = agents.find(&args.target)?;
    Ok(Plan::Agent {
        request: AgentRequest::Interact {
            thread,
            input: AgentInput::Close,
        },
        context: json!({}),
    })
}

#[derive(Deserialize)]
struct ResumeAgentArgs {
    id: String,
}

fn resume_agent(arguments: &str, agents: &Agents) -> Result<Plan, String> {
    let args: ResumeAgentArgs = parse(arguments)?;
    let thread = agents.find(&args.id)?;
    // A message reopens a closed child; an empty one that starts no turn only reopens it.
    Ok(Plan::Agent {
        request: AgentRequest::Interact {
            thread,
            input: AgentInput::Message {
                text: String::new(),
                start_turn: false,
            },
        },
        context: json!({ "thread": thread.0 }),
    })
}

/// A status as Codex's `AgentStatus` serializes it; a closed thread is Codex's `shutdown`.
fn status(status: &AgentStatus) -> Value {
    match status {
        AgentStatus::Closed => json!("shutdown"),
        status => serde_json::to_value(status).expect("statuses serialize"),
    }
}

fn str_field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

/// `path` in the workspace, resolved against `directory` when it is relative.
fn absolute(directory: &str, path: &str) -> String {
    if path.starts_with('/') {
        normalize(path)
    } else {
        normalize(&format!("{directory}/{path}"))
    }
}

fn normalize(path: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    format!("/{}", parts.join("/"))
}
