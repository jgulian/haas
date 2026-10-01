//! Codex's native tools as HaaS runs them (codex-cli 0.159.0): `exec_command`, `write_stdin` and
//! `apply_patch` become one workspace call each, the multi-agent v1 tools become agent requests,
//! and `request_user_input_async` becomes a client tool call. Each result is formatted into Codex's
//! exact output. Used by the Codex harness; start at [`plan`].

#[cfg(test)]
mod tests;

use codex_utils_string::{
    approx_bytes_for_tokens, approx_token_count, approx_tokens_from_byte_count,
    truncate_middle_chars, truncate_middle_with_token_budget,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    database::ThreadId,
    tools::{
        AgentInput, AgentRequest, AgentResponse, AgentSpawn, AgentState, AgentStatus,
        CommandResult, Fork, ShellRequest, WorkspaceRequest, WriteStdinRequest,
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
/// Codex's `apply_patch`, ported to Python so the whole patch applies in one workspace call.
const APPLY_PATCH: &str = include_str!("apply_patch.py");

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

/// How HaaS answers one native call.
pub(super) enum Plan {
    /// Answered at once with this output.
    Done(String),
    Workspace {
        request: WorkspaceRequest,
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

/// Where a session's tools act, how much tool output its model sees, and Codex's subagent
/// nicknames.
pub(super) struct Place<'a> {
    pub(super) directory: &'a str,
    pub(super) agent_names: &'a [String],
    pub(super) truncation: Truncation,
}

/// The subagents a session spawned, as its model knows them.
#[derive(Default)]
pub(super) struct Agents {
    agents: Vec<Agent>,
}

struct Agent {
    thread: ThreadId,
    nickname: String,
    /// Codex notifies the parent of the first final status after a spawn or a resume.
    watching: bool,
}

impl Agents {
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
            }),
            ("resume_agent", AgentResponse::Interacted { .. }) => {
                let thread = context["thread"].as_i64().map(ThreadId);
                if let Some(agent) = self.agents.iter_mut().find(|a| Some(a.thread) == thread) {
                    agent.watching = true;
                }
            }
            _ => {}
        }
    }

    /// The user message Codex injects when a watched child reaches a final status, which
    /// happens once per spawn or resume.
    pub(super) fn notice(&mut self, state: &AgentState) -> Option<Value> {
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

/// How HaaS runs the native call `name`. `arguments` is the function call's JSON arguments, or a
/// custom tool call's input; `thread_tool` says the thread defines a tool of that name.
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
        "request_user_input" => Ok(Plan::Done(DEFAULT_MODE.into())),
        ASYNC_QUESTION => request_user_input_async(arguments),
        "spawn_agent" => spawn_agent(arguments, agents, place.agent_names),
        "send_input" => send_input(arguments, agents),
        "wait_agent" => wait_agent(arguments, agents),
        "close_agent" => close_agent(arguments, agents),
        "resume_agent" => resume_agent(arguments, agents),
        _ if thread_tool => Ok(Plan::Thread),
        _ => Ok(Plan::Done(format!("{name} is not supported yet"))),
    };
    planned.unwrap_or_else(Plan::Done)
}

/// The output of a workspace call's native tool.
pub(super) fn finish_workspace(
    name: &str,
    context: &Value,
    result: Result<CommandResult, String>,
) -> String {
    let result = match result {
        Ok(result) => result,
        Err(error) => return format!("{name} failed: {error}"),
    };
    if name == "apply_patch" {
        return patch_output(context, &result);
    }
    exec_output(context, &result)
}

/// Runs the patch in the workspace. `arguments` is the custom call's input, or the function form's
/// JSON arguments with the patch as `input`.
fn apply_patch(arguments: &str, place: &Place) -> Plan {
    let patch = serde_json::from_str::<Value>(arguments)
        .ok()
        .and_then(|arguments| arguments["input"].as_str().map(str::to_owned))
        .unwrap_or_else(|| arguments.to_owned());
    Plan::Workspace {
        request: WorkspaceRequest::Shell(ShellRequest {
            argv: ["python3", "-c", APPLY_PATCH].map(str::to_owned).to_vec(),
            workdir: place.directory.to_owned(),
            stdin: Some(json!({ "patch": patch, "cwd": place.directory }).to_string()),
            tty: false,
            yield_time_ms: None,
            timeout_ms: None,
        }),
        context: json!({ "truncation_policy": place.truncation.policy() }),
    }
}

/// Codex's output for an `apply_patch` call: the rejection, or `format_exec_output_for_model` of
/// the applied patch's report.
fn patch_output(context: &Value, result: &CommandResult) -> String {
    let Ok(answer) = serde_json::from_str::<Value>(&result.output) else {
        return format!("apply_patch failed: {}", result.output);
    };
    if let Some(error) = answer["error"].as_str() {
        return error.to_owned();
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
        (name, response) => {
            return AgentStep::Output(format!(
                "{name} received an unexpected answer: {response:?}"
            ));
        }
    };
    AgentStep::Output(output.to_string())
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
    let workdir = match &args.workdir {
        Some(dir) if dir.starts_with('/') => normalize(dir),
        Some(dir) => normalize(&format!("{}/{dir}", place.directory)),
        None => place.directory.to_owned(),
    };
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
        request: WorkspaceRequest::Shell(ShellRequest {
            argv: vec![shell, flag.into(), args.cmd],
            workdir,
            stdin: None,
            tty: args.tty,
            yield_time_ms: Some(yield_time_ms),
            timeout_ms: None,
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
        request: WorkspaceRequest::WriteStdin(WriteStdinRequest {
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
    let bytes = result.output.as_bytes();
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
    let text = String::from_utf8_lossy(&collected).into_owned();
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
