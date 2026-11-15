use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Initialize<'a> {
    pub(super) client_info: ClientInfo<'a>,
    pub(super) capabilities: Capabilities,
}

#[derive(Serialize)]
pub(super) struct ClientInfo<'a> {
    pub(super) name: &'a str,
    pub(super) version: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Capabilities {
    pub(super) experimental_api: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadStart<'a> {
    pub(super) model: &'a str,
    pub(super) approval_policy: ApprovalPolicy,
    pub(super) sandbox: SandboxMode,
    pub(super) dynamic_tools: Vec<DynamicToolSpec<'a>>,
    pub(super) environments: Vec<TurnEnvironment<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum ApprovalPolicy {
    Never,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum SandboxMode {
    DangerFullAccess,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum DynamicToolSpec<'a> {
    #[serde(rename_all = "camelCase")]
    Function {
        name: &'a str,
        description: &'a str,
        input_schema: &'a Value,
    },
}

#[derive(Deserialize)]
pub(super) struct ThreadStarted {
    pub(super) thread: Identified,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadResume<'a> {
    pub(super) thread_id: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadRead<'a> {
    pub(super) thread_id: &'a str,
    pub(super) include_turns: bool,
}

#[derive(Deserialize)]
pub(super) struct ThreadReadResponse {
    pub(super) thread: ThreadTurns,
}

#[derive(Deserialize)]
pub(super) struct ThreadTurns {
    pub(super) turns: Vec<Value>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnStart<'a> {
    pub(super) thread_id: &'a str,
    pub(super) input: Vec<UserInput<'a>>,
    pub(super) environments: Vec<TurnEnvironment<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnEnvironment<'a> {
    pub(super) environment_id: &'a str,
    pub(super) cwd: &'a str,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum UserInput<'a> {
    Text { text: &'a str },
}

#[derive(Deserialize)]
pub(super) struct TurnStarted {
    pub(super) turn: Identified,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnInterrupt<'a> {
    pub(super) thread_id: &'a str,
    pub(super) turn_id: &'a str,
}

#[derive(Deserialize)]
pub(super) struct Identified {
    pub(super) id: String,
}

#[derive(Deserialize)]
#[serde(tag = "method")]
pub(super) enum ServerMessage {
    #[serde(rename = "item/tool/call")]
    ToolCall {
        id: RequestId,
        params: DynamicToolCall,
    },
    #[serde(rename = "turn/started")]
    TurnStarted { params: TurnStarted },
    #[serde(rename = "turn/completed")]
    TurnCompleted,
    #[serde(other)]
    Unhandled,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DynamicToolCall {
    pub(super) call_id: String,
    pub(super) tool: String,
    pub(super) arguments: Value,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub(super) enum RequestId {
    Number(i64),
    Text(String),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DynamicToolCallResponse<'a> {
    pub(super) content_items: Vec<DynamicToolOutput<'a>>,
    pub(super) success: bool,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum DynamicToolOutput<'a> {
    InputText { text: &'a str },
}
