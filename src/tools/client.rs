//! What a harness hands to the client: a native tool call it does not run itself, such as one of
//! the thread's own tools or a question for the user. The client answers with the call's output.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A tool call with the native tool's name and the arguments the model gave. The client runs it
/// however it implements that tool, such as through MCP, and answers with a tool result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolCall {
    pub name: String,
    pub arguments: Value,
}
