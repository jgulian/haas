use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{
    items::Item,
    requests::{FunctionTool, ReasoningConfig, TextConfig, ToolChoice, Truncation},
    streams::StreamEvent,
};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "object", rename = "response")]
pub(crate) struct Response {
    pub(crate) id: String,
    pub(crate) created_at: u64,
    pub(crate) completed_at: Option<u64>,
    pub(crate) status: String,
    pub(crate) incomplete_details: Option<IncompleteDetails>,
    pub(crate) model: String,
    pub(crate) previous_response_id: Option<String>,
    pub(crate) instructions: Option<String>,
    pub(crate) output: Vec<Item>,
    pub(crate) error: Option<ResponseError>,
    pub(crate) tools: Vec<FunctionTool>,
    pub(crate) tool_choice: ToolChoice,
    pub(crate) truncation: Truncation,
    pub(crate) parallel_tool_calls: bool,
    pub(crate) text: TextConfig,
    pub(crate) top_p: f64,
    pub(crate) presence_penalty: f64,
    pub(crate) frequency_penalty: f64,
    pub(crate) top_logprobs: u64,
    pub(crate) temperature: f64,
    pub(crate) reasoning: Option<ReasoningConfig>,
    pub(crate) usage: Option<Usage>,
    pub(crate) max_output_tokens: Option<u64>,
    pub(crate) max_tool_calls: Option<u64>,
    pub(crate) store: bool,
    pub(crate) background: bool,
    pub(crate) service_tier: String,
    pub(crate) metadata: Map<String, Value>,
    pub(crate) safety_identifier: Option<String>,
    pub(crate) prompt_cache_key: Option<String>,
}

impl Response {
    pub(crate) fn stream(self) -> Vec<StreamEvent> {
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
pub(crate) struct Usage {
    pub(crate) input_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) total_tokens: u64,
    pub(crate) input_tokens_details: InputTokensDetails,
    pub(crate) output_tokens_details: OutputTokensDetails,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct InputTokensDetails {
    pub(crate) cached_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct OutputTokensDetails {
    pub(crate) reasoning_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ResponseError {
    pub(crate) code: String,
    pub(crate) message: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct IncompleteDetails {
    pub(crate) reason: String,
}
