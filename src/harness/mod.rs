pub mod event;
pub mod manager;
pub mod opencode;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HarnessType {
    OpenCode,
}
