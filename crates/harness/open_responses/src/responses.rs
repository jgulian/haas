use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::items::Item;
use super::requests::{FunctionTool, ReasoningConfig, TextConfig, ToolChoice, Truncation};
use super::streams::StreamEvent;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "object", rename = "response")]
pub struct Response {
    pub id: String,
    pub created_at: u64,
    pub completed_at: Option<u64>,
    pub status: String,
    pub incomplete_details: Option<IncompleteDetails>,
    pub model: String,
    pub previous_response_id: Option<String>,
    pub instructions: Option<String>,
    pub output: Vec<Item>,
    pub error: Option<ResponseError>,
    pub tools: Vec<FunctionTool>,
    pub tool_choice: ToolChoice,
    pub truncation: Truncation,
    pub parallel_tool_calls: bool,
    pub text: TextConfig,
    pub top_p: f64,
    pub presence_penalty: f64,
    pub frequency_penalty: f64,
    pub top_logprobs: u64,
    pub temperature: f64,
    pub reasoning: Option<ReasoningConfig>,
    pub usage: Option<Usage>,
    pub max_output_tokens: Option<u64>,
    pub max_tool_calls: Option<u64>,
    pub store: bool,
    pub background: bool,
    pub service_tier: String,
    pub metadata: Map<String, Value>,
    pub safety_identifier: Option<String>,
    pub prompt_cache_key: Option<String>,
}

impl Response {
    pub fn stream(self) -> Vec<StreamEvent> {
        let mut events: Vec<StreamEvent> = (0..)
            .zip(self.output.iter().cloned())
            .map(|(index, item)| StreamEvent::OutputItemDone {
                sequence_number: index,
                output_index: index,
                item: Some(item),
            })
            .collect();
        let sequence_number = events.len() as u64;
        events.push(StreamEvent::Completed {
            sequence_number,
            response: self,
        });

        events
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub input_tokens_details: InputTokensDetails,
    pub output_tokens_details: OutputTokensDetails,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputTokensDetails {
    pub cached_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OutputTokensDetails {
    pub reasoning_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResponseError {
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IncompleteDetails {
    pub reason: String,
}
