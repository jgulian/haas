//! Translates Codex's model calls, which use OpenAI's Responses API, to Open
//! Responses, and the model's answers back.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use domain::Fault;
use harness::ModelTranslator;

const NAMESPACE_SEPARATOR: &str = "__";

/// [`ModelTranslator`] for Codex's OpenAI Responses dialect.
pub struct CodexModelTranslator;

impl ModelTranslator for CodexModelTranslator {
    type RequestState = CodexTools;

    fn translate_request(body: &[u8]) -> Result<(open_responses::Request, CodexTools), Fault> {
        model_call(body).map_err(|_| Fault::Guest("codex app server: A model call we can't read"))
    }

    fn translate_response(
        tools: CodexTools,
        response: open_responses::Response,
    ) -> (&'static str, Vec<u8>) {
        (
            "text/event-stream",
            model_answer(&tools, response).into_bytes(),
        )
    }
}

/// Codex's tools by their Open Responses names.
pub type CodexTools = HashMap<String, CodexTool>;

/// How Codex names and calls one of its tools.
#[derive(Clone, Serialize, Deserialize)]
pub struct CodexTool {
    namespace: Option<String>,
    name: String,
    custom: bool,
}

#[derive(Deserialize)]
struct CustomInput {
    input: String,
}

/// Codex's variant of Responses: OpenAI's Responses API, as far as Codex uses
/// it.
mod codex_responses {
    use serde::{Deserialize, Serialize};
    use serde_json::{Map, Value};

    #[derive(Deserialize)]
    pub(super) struct Request {
        #[serde(default)]
        pub(super) tools: Vec<ToolSpec>,
        pub(super) input: Vec<Item>,
        #[serde(flatten)]
        pub(super) rest: Map<String, Value>,
    }

    #[derive(Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub(super) enum ToolSpec {
        Function(open_responses::FunctionTool),
        Custom {
            name: String,
            description: String,
            format: CustomFormat,
        },
        Namespace {
            name: String,
            tools: Vec<ToolSpec>,
        },
    }

    #[derive(Deserialize)]
    pub(super) struct CustomFormat {
        pub(super) syntax: String,
        pub(super) definition: String,
    }

    #[derive(Deserialize, Serialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub(super) enum Item {
        Message(open_responses::Message),
        FunctionCall {
            #[serde(skip_serializing_if = "Option::is_none")]
            namespace: Option<String>,
            #[serde(flatten)]
            call: open_responses::FunctionCall,
        },
        FunctionCallOutput(open_responses::FunctionCallOutput),
        CustomToolCall {
            #[serde(skip_serializing_if = "Option::is_none")]
            id: Option<String>,
            call_id: String,
            #[serde(skip_serializing_if = "Option::is_none")]
            namespace: Option<String>,
            name: String,
            input: String,
        },
        CustomToolCallOutput {
            #[serde(skip_serializing_if = "Option::is_none")]
            id: Option<String>,
            call_id: String,
            output: open_responses::Content,
        },
        Reasoning(open_responses::Reasoning),
        Compaction(open_responses::Compaction),
    }
}

impl codex_responses::ToolSpec {
    fn flatten(self, namespace: Option<&str>) -> Vec<(open_responses::FunctionTool, CodexTool)> {
        match self {
            codex_responses::ToolSpec::Function(tool) => {
                let codex_tool = CodexTool {
                    namespace: namespace.map(str::to_owned),
                    name: tool.name.clone(),
                    custom: false,
                };
                let tool = open_responses::FunctionTool {
                    name: open_responses_name(namespace, &tool.name),
                    ..tool
                };

                vec![(tool, codex_tool)]
            }
            codex_responses::ToolSpec::Custom {
                name,
                description,
                format,
            } => {
                let input = format!(
                    "Text in this {} grammar:\n{}",
                    format.syntax, format.definition
                );
                let tool = open_responses::FunctionTool {
                    name: open_responses_name(namespace, &name),
                    description: Some(description),
                    parameters: Some(json!({
                        "type": "object",
                        "properties": {"input": {"type": "string", "description": input}},
                        "required": ["input"],
                        "additionalProperties": false,
                    })),
                    strict: None,
                };
                let codex_tool = CodexTool {
                    namespace: namespace.map(str::to_owned),
                    name,
                    custom: true,
                };

                vec![(tool, codex_tool)]
            }
            codex_responses::ToolSpec::Namespace { name, tools } => tools
                .into_iter()
                .flat_map(|tool| tool.flatten(Some(&name)))
                .collect(),
        }
    }
}

impl codex_responses::Item {
    fn from_open_responses(
        item: open_responses::Item,
        tools: &CodexTools,
    ) -> codex_responses::Item {
        match item {
            open_responses::Item::Message(message) => codex_responses::Item::Message(message),
            open_responses::Item::FunctionCall(call) => match tools.get(&call.name) {
                Some(CodexTool {
                    namespace,
                    name,
                    custom: true,
                }) => codex_responses::Item::CustomToolCall {
                    id: call.id,
                    call_id: call.call_id,
                    namespace: namespace.clone(),
                    name: name.clone(),
                    input: serde_json::from_str::<CustomInput>(&call.arguments)
                        .map_or(call.arguments, |custom| custom.input),
                },
                Some(CodexTool {
                    namespace,
                    name,
                    custom: false,
                }) => codex_responses::Item::FunctionCall {
                    namespace: namespace.clone(),
                    call: open_responses::FunctionCall {
                        name: name.clone(),
                        ..call
                    },
                },
                None => codex_responses::Item::FunctionCall {
                    namespace: None,
                    call,
                },
            },
            open_responses::Item::FunctionCallOutput(output) => {
                codex_responses::Item::FunctionCallOutput(output)
            }
            open_responses::Item::Reasoning(reasoning) => {
                codex_responses::Item::Reasoning(reasoning)
            }
            open_responses::Item::Compaction(compaction) => {
                codex_responses::Item::Compaction(compaction)
            }
        }
    }

    fn into_open_responses(self) -> open_responses::Item {
        match self {
            codex_responses::Item::Message(message) => open_responses::Item::Message(message),
            codex_responses::Item::FunctionCall { namespace, call } => {
                open_responses::Item::FunctionCall(open_responses::FunctionCall {
                    name: open_responses_name(namespace.as_deref(), &call.name),
                    ..call
                })
            }
            codex_responses::Item::FunctionCallOutput(output) => {
                open_responses::Item::FunctionCallOutput(output)
            }
            codex_responses::Item::CustomToolCall {
                id,
                call_id,
                namespace,
                name,
                input,
            } => open_responses::Item::FunctionCall(open_responses::FunctionCall {
                id,
                call_id,
                name: open_responses_name(namespace.as_deref(), &name),
                arguments: json!({"input": input}).to_string(),
                status: None,
            }),
            codex_responses::Item::CustomToolCallOutput {
                id,
                call_id,
                output,
            } => open_responses::Item::FunctionCallOutput(open_responses::FunctionCallOutput {
                id,
                call_id,
                output,
                status: None,
            }),
            codex_responses::Item::Reasoning(reasoning) => {
                open_responses::Item::Reasoning(reasoning)
            }
            codex_responses::Item::Compaction(compaction) => {
                open_responses::Item::Compaction(compaction)
            }
        }
    }
}

/// Reads a model call Codex made. A namespaced tool is flattened to one
/// function named `{namespace}__{name}`, and a custom tool becomes a function
/// whose one argument, `input`, is the custom tool's text. The [`CodexTools`]
/// give the model's answer back to Codex in [`model_answer`].
pub(super) fn model_call(
    body: &[u8],
) -> Result<(open_responses::Request, CodexTools), serde_json::Error> {
    let codex_responses::Request { tools, input, rest } = serde_json::from_slice(body)?;
    let mut request: open_responses::Request = serde_json::from_value(Value::Object(rest))?;
    let (tools, codex_tools): (Vec<_>, Vec<_>) = tools
        .into_iter()
        .flat_map(|tool| tool.flatten(None))
        .unzip();
    let codex_tools = tools
        .iter()
        .map(|tool| tool.name.clone())
        .zip(codex_tools)
        .collect();
    request.tools = Some(tools);
    request.input = Some(open_responses::Input::Items(
        input
            .into_iter()
            .map(codex_responses::Item::into_open_responses)
            .collect(),
    ));

    Ok((request, codex_tools))
}

/// The model's answer as the stream Codex reads, with its tool calls named and
/// shaped as Codex gave them in the call's [`CodexTools`].
pub(super) fn model_answer(tools: &CodexTools, response: open_responses::Response) -> String {
    let output: Vec<Value> = response
        .output
        .iter()
        .map(|item| {
            let item = codex_responses::Item::from_open_responses(item.clone(), tools);
            serde_json::to_value(item).expect("An item is JSON")
        })
        .collect();

    response
        .stream()
        .iter()
        .map(|event| {
            let mut data = serde_json::to_value(event).expect("A stream event is JSON");
            match event {
                open_responses::StreamEvent::OutputItemDone { output_index, .. } => {
                    data["item"] = output[*output_index as usize].clone();
                }
                open_responses::StreamEvent::Completed { .. } => {
                    data["response"]["output"] = output.clone().into();
                }
            }

            open_responses::server_sent_event(&data)
        })
        .collect()
}

/// The Open Responses name of Codex's tool `name` in `namespace`.
pub(super) fn open_responses_name(namespace: Option<&str>, name: &str) -> String {
    match namespace {
        Some(namespace) => format!("{namespace}{NAMESPACE_SEPARATOR}{name}"),
        None => name.to_owned(),
    }
}
