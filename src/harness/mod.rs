pub mod event;
pub mod manager;
pub mod opencode;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HarnessType {
    OpenCode,
}
