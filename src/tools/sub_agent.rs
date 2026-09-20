use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum SubAgent {
    Create {
        prompt: String,
        system_prompt: Option<String>,
        model: String,
        block_on_completion: bool,
    },
}
