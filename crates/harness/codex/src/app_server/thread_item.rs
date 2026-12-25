//! The items of Codex's turns, as `thread/read` gives them, and the Open
//! Responses items they become.

use serde::Deserialize;
use serde_json::{Value, json};

/// The tool a [`ThreadItem::CommandExecution`] becomes a call to: the one Codex
/// runs commands with under the `unified_exec` shell type `model_defaults.json`
/// sets.
const COMMAND_TOOL: &str = "exec_command";

/// What Codex puts before an MCP server's name to make the namespace of the
/// server's tools.
const MCP_NAMESPACE_PREFIX: &str = "mcp__";

/// What goes between a tool's namespace and its name in its Open Responses
/// name.
const NAMESPACE_SEPARATOR: &str = "__";

/// One item of a Codex turn. Items of the types haas doesn't translate are
/// [`ThreadItem::Untranslated`].
#[derive(Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub(super) enum ThreadItem {
    /// A user's message: a turn's input or a steer.
    UserMessage {
        id: String,
        content: Vec<UserContent>,
    },
    /// A message from the model.
    AgentMessage {
        id: String,
        text: String,
        phase: Option<open_responses::Phase>,
    },
    /// The model's reasoning: its summary and, when the model gives it, its
    /// text.
    Reasoning {
        id: String,
        summary: Vec<String>,
        content: Vec<String>,
    },
    /// A command the model ran, with what it printed. `id` is the call's ID.
    CommandExecution {
        id: String,
        command: String,
        aggregated_output: Option<String>,
        status: Status,
    },
    /// A call to MCP server `server`'s `tool`, with its `result` or its
    /// `error`. `id` is the call's ID.
    McpToolCall {
        id: String,
        server: String,
        tool: String,
        arguments: Value,
        result: Option<McpToolResult>,
        error: Option<Value>,
        status: Status,
    },
    /// An item haas doesn't translate, like a context compaction or a web
    /// search.
    #[serde(other)]
    Untranslated,
}

/// Where a turn, a command or an MCP tool call is.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Status {
    InProgress,
    /// It ended, however it did.
    #[serde(other)]
    Ended,
}

/// One part of a [`ThreadItem::UserMessage`].
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum UserContent {
    /// Text the user wrote.
    Text { text: String },
    /// A part that isn't text, like an image.
    #[serde(other)]
    Untranslated,
}

/// What an MCP tool returned to a [`ThreadItem::McpToolCall`].
#[derive(Deserialize)]
pub(super) struct McpToolResult {
    /// The parts of what it returned, in order.
    content: Vec<McpContent>,
}

/// One part of an [`McpToolResult`].
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum McpContent {
    /// Text the tool returned.
    Text { text: String },
    /// A part that isn't text, like an image or a resource.
    #[serde(other)]
    Untranslated,
}

impl ThreadItem {
    /// Whether the item isn't a command or an MCP tool call that's still running,
    /// which has no output yet.
    pub(super) fn is_finished(&self) -> bool {
        match self {
            ThreadItem::CommandExecution { status, .. }
            | ThreadItem::McpToolCall { status, .. } => *status == Status::Ended,
            ThreadItem::UserMessage { .. }
            | ThreadItem::AgentMessage { .. }
            | ThreadItem::Reasoning { .. }
            | ThreadItem::Untranslated => true,
        }
    }

    /// The Open Responses items this item becomes, which are the same each
    /// time, so a history of them only grows by appending. A message or
    /// reasoning becomes one of its own. A command or an MCP tool call
    /// becomes a function call and its output, with an MCP tool named
    /// `mcp__{server}__{tool}`. An untranslated item becomes none.
    ///
    /// It loses what Codex's thread doesn't keep: reasoning's encrypted
    /// content, and the arguments the model ran a command with, so the call
    /// gets the command Codex ran as `cmd`. It also drops a command's exit
    /// code and the parts of a user message or MCP tool result that aren't
    /// text.
    pub(super) fn into_open_responses(self) -> Vec<open_responses::Item> {
        match self {
            ThreadItem::UserMessage { id, content } => {
                let parts = content
                    .into_iter()
                    .filter_map(|part| match part {
                        UserContent::Text { text } => {
                            Some(open_responses::ContentPart::InputText { text })
                        }
                        UserContent::Untranslated => None,
                    })
                    .collect();

                vec![open_responses::Item::Message(open_responses::Message {
                    id: Some(id),
                    role: open_responses::Role::User,
                    content: open_responses::Content::Parts(parts),
                    status: None,
                    phase: None,
                })]
            }
            ThreadItem::AgentMessage { id, text, phase } => {
                vec![open_responses::Item::Message(open_responses::Message {
                    id: Some(id),
                    role: open_responses::Role::Assistant,
                    content: open_responses::Content::Parts(vec![
                        open_responses::ContentPart::OutputText {
                            text,
                            annotations: Vec::new(),
                            logprobs: None,
                        },
                    ]),
                    status: Some(open_responses::Status::Completed),
                    phase,
                })]
            }
            ThreadItem::Reasoning {
                id,
                summary,
                content,
            } => {
                let summary = summary
                    .into_iter()
                    .map(|text| open_responses::ContentPart::SummaryText { text })
                    .collect();
                let content = (!content.is_empty()).then(|| {
                    content
                        .into_iter()
                        .map(|text| open_responses::ContentPart::ReasoningText { text })
                        .collect()
                });

                vec![open_responses::Item::Reasoning(open_responses::Reasoning {
                    id: Some(id),
                    summary,
                    content,
                    encrypted_content: None,
                })]
            }
            ThreadItem::CommandExecution {
                id,
                command,
                aggregated_output,
                ..
            } => function_call_and_output(
                id,
                COMMAND_TOOL.to_owned(),
                &json!({"cmd": command}),
                open_responses::Content::Text(aggregated_output.unwrap_or_default()),
            ),
            ThreadItem::McpToolCall {
                id,
                server,
                tool,
                arguments,
                result,
                error,
                ..
            } => {
                let name = format!("{MCP_NAMESPACE_PREFIX}{server}{NAMESPACE_SEPARATOR}{tool}");
                let output = match (result, error) {
                    (_, Some(error)) => open_responses::Content::Text(error.to_string()),
                    (Some(result), None) => result.into_content(),
                    (None, None) => open_responses::Content::Text(String::new()),
                };

                function_call_and_output(id, name, &arguments, output)
            }
            ThreadItem::Untranslated => Vec::new(),
        }
    }
}

impl McpToolResult {
    /// The result's text parts, as Codex gives them to the model.
    fn into_content(self) -> open_responses::Content {
        let parts = self
            .content
            .into_iter()
            .filter_map(|part| match part {
                McpContent::Text { text } => Some(open_responses::ContentPart::InputText { text }),
                McpContent::Untranslated => None,
            })
            .collect();

        open_responses::Content::Parts(parts)
    }
}

/// A call to tool `name` with `arguments`, and its `output`, both under
/// `call_id`.
fn function_call_and_output(
    call_id: String,
    name: String,
    arguments: &Value,
    output: open_responses::Content,
) -> Vec<open_responses::Item> {
    vec![
        open_responses::Item::FunctionCall(open_responses::FunctionCall {
            id: None,
            call_id: call_id.clone(),
            name,
            arguments: arguments.to_string(),
            status: None,
        }),
        open_responses::Item::FunctionCallOutput(open_responses::FunctionCallOutput {
            id: None,
            call_id,
            output,
            status: None,
        }),
    ]
}
