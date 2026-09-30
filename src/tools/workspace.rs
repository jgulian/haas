//! The two workspace tools every native harness tool maps onto, as a harness sends them and
//! the workspace answers them. `tests/fixtures/tools.json` pins the JSON. Types only: the
//! workspace manager runs them. Start at [`WorkspaceRequest`].

use serde::{Deserialize, Serialize};

/// A request for the workspace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tool", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceRequest {
    Shell(ShellRequest),
    WriteStdin(WriteStdinRequest),
}

/// Run a command in the workspace. Without `yield_time_ms` it runs to completion; with it, the
/// call returns after that long with the output so far and, if the command still runs, a session
/// ID for [`WriteStdinRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShellRequest {
    /// The program and its arguments. No shell is added; a harness names its own.
    pub argv: Vec<String>,
    /// The absolute working directory inside the workspace.
    pub workdir: String,
    /// Written to the command's standard input, which is then closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdin: Option<String>,
    /// Run the command in a pseudo-terminal.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tty: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yield_time_ms: Option<u64>,
    /// Kill the command once this has passed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

/// Write to a running command's standard input, or poll it when `chars` is empty. It returns
/// the output produced since the last call after `yield_time_ms`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteStdinRequest {
    pub session_id: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub chars: String,
    pub yield_time_ms: u64,
}

/// The workspace's answer to a [`WorkspaceRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceResult {
    /// The command ran, whatever its exit code.
    Command(CommandResult),
    /// The workspace could not run it, for example because the session is unknown.
    Error(String),
}

/// What a command produced, for both workspace tools.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandResult {
    /// Standard output and error merged in arrival order, as lossy UTF-8.
    pub output: String,
    /// Set once the command has exited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Set while the command still runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<u64>,
    /// The command was killed at `timeout_ms`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub timed_out: bool,
    pub wall_time_ms: u64,
}
