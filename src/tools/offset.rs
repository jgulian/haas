use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileOffset {
    Start(usize),
    End(isize),
}

impl Default for FileOffset {
    fn default() -> Self {
        Self::Start(0)
    }
}
