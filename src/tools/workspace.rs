//! What a harness or a client asks of the workspace: its metadata, its clock, one of the two
//! workspace tools every native harness tool maps onto, a message in the harness's own protocol,
//! a file copied out or in, a snapshot, or only a checkpoint, each optionally checkpointed. `tests/fixtures/tools.json` pins the JSON.
//! Types only: the workspace service answers them. Start at [`WorkspaceRequest`].

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// A request for the workspace: what to do, and whether its answer must be durable.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkspaceRequest {
    #[serde(flatten)]
    pub tool: WorkspaceTool,
    /// Commit a save holding this request's effects, and every earlier request's, in the same
    /// transaction as its answer. An answer without one is speculative: if the workspace is
    /// restored from an earlier save, the answer and everything its thread did after it are
    /// rolled back, and the request runs again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub checkpoint: bool,
}

/// What a [`WorkspaceRequest`] asks the workspace to do.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "tool", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceTool {
    /// The workspace's [`WorkspaceMetadata`]. A harness asks once, before its first turn.
    #[schema(title = "Metadata")]
    Metadata,
    /// The guest's clock: what time it is for the model. A harness asks before every turn, and
    /// whenever the model asks the time.
    #[schema(title = "Clock")]
    Clock,
    #[schema(title = "Shell")]
    Shell(ShellRequest),
    #[schema(title = "WriteStdin")]
    WriteStdin(WriteStdinRequest),
    #[schema(title = "Operation")]
    Operation(OperationRequest),
    /// Copy one file, relative to the working directory, into the file store.
    #[schema(title = "ReadFile")]
    ReadFile { path: String },
    /// Copy the file-store object `key` to `path`, relative to the working directory, creating
    /// its directories and replacing any file there.
    #[schema(title = "WriteFile")]
    WriteFile { path: String, key: String },
    /// Copy a gzip tarball of the working directory's files into the file store: those an
    /// `include` glob selects, or all of them without any, and no `exclude` glob does. Globs
    /// follow `.gitignore`, as `runner.py`'s `files` describes.
    #[schema(title = "Snapshot")]
    Snapshot {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        include: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        exclude: Vec<String>,
    },
    /// Nothing but a checkpoint, which this request always takes whatever its `checkpoint` says.
    /// The harness manager sends it ahead of a request that waits for durability; harnesses
    /// never see it.
    #[schema(title = "Checkpoint")]
    Checkpoint,
}

/// Run a command in the workspace. Without `yield_time_ms` it runs to completion; with it, the
/// call returns after that long with the output so far and, if the command still runs, a session
/// ID for [`WriteStdinRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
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
    /// Kill the command once this has passed: SIGTERM to its process group, then SIGKILL if it
    /// still runs 3 s later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    pub after_exit: AfterExit,
}

/// What happens to the rest of a command's process group, such as `cmd &`, once the command
/// itself exits. Each harness picks the rule its upstream follows; processes that left the group
/// are never touched.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AfterExit {
    /// SIGKILL the group, as Codex does when it drops a finished session.
    KillGroup,
    /// SIGTERM the group only if the command exited non-zero, as OpenCode's process library
    /// does; after a zero exit the group keeps running.
    KillGroupOnFailure,
}

/// Write to a running command's standard input, or poll it when `chars` is empty. It returns
/// the output produced since the last call after `yield_time_ms`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WriteStdinRequest {
    pub session_id: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub chars: String,
    pub yield_time_ms: u64,
}

/// One request in a protocol the harness defines, such as Codex's exec-server, for the guest
/// program named `handler` to answer. The workspace passes `body` to it unread and answers with
/// [`WorkspaceResult::Operation`] whenever the handler does, or with [`WorkspaceResult::Error`]
/// when no such handler runs in the guest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationRequest {
    pub handler: String,
    pub body: serde_json::Value,
}

/// The workspace's answer to a [`WorkspaceRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceResult {
    Metadata(WorkspaceMetadata),
    /// The guest's clock, as milliseconds since the Unix epoch.
    Clock(#[serde(with = "chrono::serde::ts_milliseconds")] DateTime<Utc>),
    /// The command ran, whatever its exit code.
    Command(CommandResult),
    /// The handler's answer to an [`OperationRequest`], as it gave it.
    Operation(serde_json::Value),
    /// The workspace could not run it, for example because the session is unknown.
    Error(String),
    /// The workspace's files refused a `read_file` or `write_file`.
    FileError(FileError),
    /// A file or snapshot copied into the file store, at `key`, `size` bytes long.
    File {
        key: String,
        size: u64,
    },
    /// `write_file` replaced the file.
    Written,
    /// The answer to [`WorkspaceTool::Checkpoint`]: the save holding every earlier request is
    /// committed.
    Checkpoint,
}

/// Why the workspace's files refused a `read_file` or `write_file`. Each depends only on what
/// the workspace holds, so asking again gets the same answer until something changes it. A
/// `read_file` finds the path before it opens the file, and the kinds keep the two apart, since
/// harnesses word them differently.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileError {
    /// Nothing is at the path.
    Missing,
    /// A directory on the way to the path is something else.
    NotDirectory,
    /// The path loops through symbolic links.
    SymlinkLoop,
    NameTooLong,
    /// A directory on the way to the path may not be searched.
    SearchDenied,
    IsDirectory,
    /// `read_file` reads only regular files; a FIFO, device or socket is refused unread.
    NotRegularFile,
    /// The guest user may not read or write the file.
    PermissionDenied,
    /// The file system forbids it whatever the permissions, as for an immutable file.
    NotPermitted,
    /// The disk, or the user's quota, is full.
    NoSpace,
    ReadOnly,
}

impl fmt::Display for FileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Missing => "No such file or directory",
            Self::NotDirectory => "Not a directory",
            Self::SymlinkLoop => "Too many levels of symbolic links",
            Self::NameTooLong => "File name too long",
            Self::SearchDenied | Self::PermissionDenied => "Permission denied",
            Self::IsDirectory => "Is a directory",
            Self::NotRegularFile => "Not a regular file",
            Self::NotPermitted => "Operation not permitted",
            Self::NoSpace => "No space left on device",
            Self::ReadOnly => "Read-only file system",
        })
    }
}

/// How long a thread's commands have run in the workspace, counting time when several run at
/// once only once: a command counts from when it started in the guest until it exited, and the
/// time a VM spends saved adds nothing. Every workspace response carries it; the harness never
/// shows it to the model.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandTime {
    /// How much `total_ms` grew since the thread's previous workspace response.
    pub step_ms: u64,
    /// The thread's command time so far.
    pub total_ms: u64,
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

/// Where the model's tools act, as the workspace answers the harness's metadata request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceMetadata {
    /// The absolute working directory inside the workspace.
    pub directory: String,
    /// The root of the Git repository containing `directory`, if there is one.
    pub git_root: Option<String>,
    /// The workspace's operating system, such as `linux`.
    pub platform: String,
}
