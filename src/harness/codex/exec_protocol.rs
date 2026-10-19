//! Codex's exec-server protocol as Rust types, so that what Codex sends is parsed, sent on and
//! answered as these rather than as unread JSON. They are copied from `codex-rs/exec-server-protocol`
//! (and the `codex-file-system` types it uses) at `rust-v0.163.0`, with the same field names,
//! defaults and omissions, so a message encodes back as Codex's own types would encode it.
//! `exec_server/README.md` describes each method.
//!
//! Paths are `file:` URIs, kept as strings. Three fields are Codex's own sandbox and network
//! policies, which Codex builds from its configuration and only its own exec-server reads, so
//! they stay JSON: [`CodexPolicy`]. Fields are refused when unknown, so a Codex that sends
//! something these types don't hold fails instead of losing it.
//!
//! Start at [`CodexRequest`].
#[cfg(test)]
mod tests;

use std::collections::{BTreeSet, HashMap};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

/// A request Codex sends an exec-server, by its method. Every request but `initialize` is passed
/// to the guest's server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", deny_unknown_fields)]
pub(super) enum CodexRequest {
    #[serde(rename = "initialize")]
    Initialize(InitializeParams),
    /// Codex sends these two with `null` parameters.
    #[serde(rename = "environment/info")]
    EnvironmentInfo(()),
    #[serde(rename = "environment/status")]
    EnvironmentStatus(()),
    #[serde(rename = "environmentConfig/read")]
    EnvironmentConfigRead(EnvironmentConfigReadParams),
    #[serde(rename = "process/start")]
    ProcessStart(Box<ProcessStartParams>),
    #[serde(rename = "process/read")]
    ProcessRead(ProcessReadParams),
    #[serde(rename = "process/write")]
    ProcessWrite(ProcessWriteParams),
    #[serde(rename = "process/signal")]
    ProcessSignal(ProcessSignalParams),
    #[serde(rename = "process/terminate")]
    ProcessTerminate(ProcessParams),
    #[serde(rename = "fs/readFile")]
    FsReadFile(FsPathParams),
    #[serde(rename = "fs/open")]
    FsOpen(FsOpenParams),
    #[serde(rename = "fs/readBlock")]
    FsReadBlock(FsReadBlockParams),
    #[serde(rename = "fs/writeBlock")]
    FsWriteBlock(FsWriteBlockParams),
    #[serde(rename = "fs/close")]
    FsClose(FsHandleParams),
    #[serde(rename = "fs/writeFile")]
    FsWriteFile(FsWriteFileParams),
    #[serde(rename = "fs/createDirectory")]
    FsCreateDirectory(FsCreateDirectoryParams),
    #[serde(rename = "fs/getMetadata")]
    FsGetMetadata(FsPathParams),
    #[serde(rename = "fs/canonicalize")]
    FsCanonicalize(FsUnfollowedPathParams),
    #[serde(rename = "fs/readDirectory")]
    FsReadDirectory(FsUnfollowedPathParams),
    #[serde(rename = "fs/walk")]
    FsWalk(FsWalkParams),
    #[serde(rename = "fs/remove")]
    FsRemove(FsRemoveParams),
    #[serde(rename = "fs/copy")]
    FsCopy(FsCopyParams),
    #[serde(rename = "capabilities/discoverV2")]
    CapabilitiesDiscover(CapabilitiesDiscoverParams),
    #[serde(rename = "capabilityRoots/discoverV1")]
    CapabilityRootsDiscover(CapabilityRootsDiscoverParams),
    #[serde(rename = "http/request")]
    HttpRequest(HttpRequestParams),
}

/// The answer to a [`CodexRequest`], as a JSON-RPC response holds it: `{"result": …}` or
/// `{"error": …}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum CodexAnswer {
    Result(Box<CodexResult>),
    Error(RpcError),
}

/// A successful answer's result, of the type its request's method returns.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub(super) enum CodexResult {
    Initialize(InitializeResult),
    EnvironmentInfo(EnvironmentInfo),
    EnvironmentStatus(EnvironmentStatus),
    EnvironmentConfigRead(EnvironmentConfigReadResult),
    ProcessStart(ProcessStartResult),
    ProcessRead(ProcessReadResult),
    ProcessWrite(ProcessWriteResult),
    ProcessTerminate(ProcessTerminateResult),
    FsReadFile(FsReadFileResult),
    FsOpen(FsHandleResult),
    FsReadBlock(FsReadBlockResult),
    FsGetMetadata(FsGetMetadataResult),
    FsCanonicalize(FsCanonicalizeResult),
    FsReadDirectory(FsReadDirectoryResult),
    FsWalk(FsWalkResult),
    CapabilitiesDiscover(CapabilitiesDiscoverResult),
    CapabilityRootsDiscover(CapabilityRootsDiscoverResult),
    HttpRequest(HttpRequestResult),
    /// The `{}` of `process/signal`, `fs/writeBlock`, `fs/close`, `fs/writeFile`,
    /// `fs/createDirectory`, `fs/remove` and `fs/copy`.
    Empty(Empty),
}

/// A JSON-RPC error, whose code Codex turns into an I/O error's kind.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RpcError {
    pub(super) code: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) data: Option<Value>,
    pub(super) message: String,
}

/// A notification an exec-server pushes to Codex about one of its processes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", deny_unknown_fields)]
pub(super) enum ProcessNotification {
    #[serde(rename = "process/output")]
    Output(ProcessOutputNotification),
    #[serde(rename = "process/exited")]
    Exited(ProcessExitedNotification),
    #[serde(rename = "process/closed")]
    Closed(ProcessClosedNotification),
}

/// One of Codex's sandbox or network policies, which only Codex's own exec-server reads.
pub(super) type CodexPolicy = Value;

/// Bytes, as base64 on the wire.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Base64(pub(super) Vec<u8>);

/// An empty object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Empty {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct InitializeParams {
    pub(super) client_name: String,
    #[serde(default)]
    pub(super) resume_session_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct InitializeResult {
    pub(super) session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) environment_info: Option<EnvironmentInfo>,
}

/// The environment an exec-server runs commands in.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct EnvironmentInfo {
    shell: ShellInfo,
    /// `0.0.0` when unknown.
    #[serde(default = "unknown_executor_version")]
    executor_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_id: Option<String>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    user_home_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    platform_os: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    prepend_path_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    temporary_directories: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    temp_dir: Option<String>,
    #[serde(default)]
    capabilities: EnvironmentCapabilities,
}

fn unknown_executor_version() -> String {
    "0.0.0".to_owned()
}

/// The optional features an exec-server supports, which Codex checks before using them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EnvironmentCapabilities {
    #[serde(default)]
    network_proxy_launch: bool,
    #[serde(default)]
    capability_discovery_sandbox: bool,
    #[serde(default)]
    capability_discovery_v2: bool,
    #[serde(default)]
    environment_config_read: bool,
    #[serde(default)]
    http_header_env_vars: bool,
    #[serde(default)]
    sandboxed_file_streaming: bool,
    #[serde(default)]
    file_write_streaming: bool,
    #[serde(default)]
    shell_snapshot_v2: bool,
    #[serde(default)]
    windows_mxc: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    linux_root_write_preserves_devices: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    linux_approved_root_write_preserves_restrictions: bool,
}

/// A shell, by its name, such as `bash`, and its executable.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ShellInfo {
    name: String,
    path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EnvironmentStatus {
    status: EnvironmentStatusKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum EnvironmentStatusKind {
    Ready,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct EnvironmentConfigReadParams {
    cwd: String,
    /// TOML key paths.
    config_paths: Vec<Vec<String>>,
    requirements_paths: Vec<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct EnvironmentConfigReadResult {
    user_home_dir: Option<String>,
    codex_home_dir: String,
    hostname: Option<String>,
    config: ConfigLayerStack,
    requirements: ConfigLayerStack,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ConfigLayerStack {
    layers: Vec<ConfigLayer>,
    cloud_insertion_index: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ConfigLayer {
    source: String,
    base_dir: String,
    toml: String,
}

/// `process/start`'s parameters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessStartParams {
    /// Chosen by Codex, unique on the connection.
    pub(super) process_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) metadata: Option<ProcessMetadata>,
    pub(super) argv: Vec<String>,
    pub(super) cwd: String,
    #[serde(default)]
    env_policy: Option<EnvPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shell_snapshot: Option<ShellSnapshot>,
    env: HashMap<String, String>,
    tty: bool,
    #[serde(default)]
    pipe_stdin: bool,
    arg0: Option<String>,
    #[serde(default)]
    sandbox: Option<CodexPolicy>,
    #[serde(default)]
    enforce_managed_network: bool,
    #[serde(default)]
    managed_network: Option<CodexPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    network_proxy: Option<CodexPolicy>,
}

/// The model's tool call a process runs for.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) tool_call_id: Option<String>,
}

/// How a process's `env` combines with the environment's own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EnvPolicy {
    inherit: EnvInherit,
    ignore_default_excludes: bool,
    exclude: Vec<String>,
    set: HashMap<String, String>,
    include_only: Vec<String>,
}

/// Which of the environment's own variables a process starts from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum EnvInherit {
    /// The platform's core variables, such as `HOME` and `PATH`.
    Core,
    All,
    None,
}

/// Shell state to restore, scoped to one attachment of the session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ShellSnapshot {
    scope_id: String,
    shell: ShellInfo,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessStartResult {
    process_id: String,
    #[serde(default)]
    sandbox_type: Option<SandboxType>,
}

/// The platform sandbox a process runs in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum SandboxType {
    None,
    MacosSeatbelt,
    LinuxSeccomp,
    WindowsRestrictedToken,
    WindowsMxc,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessReadParams {
    pub(super) process_id: String,
    pub(super) after_seq: Option<u64>,
    pub(super) max_bytes: Option<u64>,
    pub(super) wait_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessReadResult {
    pub(super) chunks: Vec<OutputChunk>,
    /// Counts the process's exit and close too.
    pub(super) next_seq: u64,
    pub(super) exited: bool,
    pub(super) exit_code: Option<i32>,
    pub(super) closed: bool,
    pub(super) failure: Option<String>,
    #[serde(default)]
    pub(super) sandbox_denied: bool,
}

/// Output a process printed, numbered in its sequence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OutputChunk {
    pub(super) seq: u64,
    pub(super) stream: OutputStream,
    pub(super) chunk: Base64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum OutputStream {
    Stdout,
    Stderr,
    Pty,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessWriteParams {
    process_id: String,
    chunk: Base64,
    /// Accepted once per process, however often it's sent.
    write_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProcessWriteResult {
    status: WriteStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum WriteStatus {
    Accepted,
    UnknownProcess,
    StdinClosed,
    Starting,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessSignalParams {
    process_id: String,
    signal: ProcessSignal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum ProcessSignal {
    Interrupt,
}

/// The parameters of a request that names only a process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessParams {
    process_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProcessTerminateResult {
    /// Whether the process was running or still starting.
    running: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessOutputNotification {
    pub(super) process_id: String,
    pub(super) seq: u64,
    pub(super) stream: OutputStream,
    pub(super) chunk: Base64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessExitedNotification {
    pub(super) process_id: String,
    pub(super) seq: u64,
    pub(super) exit_code: i32,
    #[serde(default)]
    pub(super) sandbox_denied: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProcessClosedNotification {
    pub(super) process_id: String,
    pub(super) seq: u64,
}

/// The parameters of `fs/readFile` and `fs/getMetadata`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsPathParams {
    path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    follow_symlinks: Option<bool>,
    sandbox: Option<CodexPolicy>,
}

/// The parameters of `fs/canonicalize` and `fs/readDirectory`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FsUnfollowedPathParams {
    path: String,
    sandbox: Option<CodexPolicy>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsReadFileResult {
    data_base64: Base64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsOpenParams {
    handle_id: String,
    path: String,
    #[serde(default)]
    mode: FsOpenMode,
    sandbox: Option<CodexPolicy>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum FsOpenMode {
    #[default]
    Read,
    /// Create the file, or empty it.
    Replace,
}

/// The parameters of `fs/close`, and `fs/open`'s result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsHandleParams {
    handle_id: String,
}

pub(super) type FsHandleResult = FsHandleParams;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsReadBlockParams {
    handle_id: String,
    offset: u64,
    len: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FsReadBlockResult {
    chunk: Base64,
    eof: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsWriteBlockParams {
    handle_id: String,
    offset: u64,
    /// Non-empty, at most 1 MiB.
    chunk: Base64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsWriteFileParams {
    path: String,
    data_base64: Base64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    follow_symlinks: Option<bool>,
    sandbox: Option<CodexPolicy>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsCreateDirectoryParams {
    path: String,
    recursive: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    follow_symlinks: Option<bool>,
    sandbox: Option<CodexPolicy>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsGetMetadataResult {
    is_directory: bool,
    is_file: bool,
    is_symlink: bool,
    size: u64,
    created_at_ms: i64,
    modified_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FsCanonicalizeResult {
    path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FsReadDirectoryResult {
    entries: Vec<FsDirectoryEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FsDirectoryEntry {
    file_name: String,
    is_directory: bool,
    is_file: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FsWalkParams {
    path: String,
    options: FsWalkOptions,
    sandbox: Option<CodexPolicy>,
}

/// Bounds for a recursive walk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FsWalkOptions {
    max_depth: u64,
    /// Counting the root.
    max_directories: u64,
    max_entries: u64,
    follow_directory_symlinks: bool,
    /// Hidden directories are returned but not walked into.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    prune_hidden_directories: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FsWalkResult {
    entries: Vec<FsWalkEntry>,
    errors: Vec<FsWalkError>,
    truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FsWalkEntry {
    path: String,
    kind: FsWalkEntryKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum FsWalkEntryKind {
    Directory,
    File,
}

/// A path the walk couldn't look into.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FsWalkError {
    path: String,
    message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsRemoveParams {
    path: String,
    recursive: Option<bool>,
    force: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    follow_symlinks: Option<bool>,
    sandbox: Option<CodexPolicy>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FsCopyParams {
    source_path: String,
    destination_path: String,
    recursive: bool,
    sandbox: Option<CodexPolicy>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CapabilitiesDiscoverParams {
    cwd: String,
    #[serde(default)]
    sandbox: Option<CodexPolicy>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CapabilitiesDiscoverResult {
    plugins: Vec<Plugin>,
    skills: Vec<Skill>,
    #[serde(default)]
    warnings: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Plugin {
    id: String,
    remote_plugin_id: Option<String>,
    version: String,
    root: String,
    files: PluginFiles,
    skills: Vec<Skill>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Skill {
    name: String,
    #[serde(default)]
    namespace: Option<String>,
    description: String,
    #[serde(default)]
    short_description: Option<String>,
    path: String,
    metadata: Option<TextFile>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TextFile {
    path: String,
    contents: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginFiles {
    manifest: TextFile,
    #[serde(default)]
    mcp_config: Option<TextFile>,
    #[serde(default)]
    apps_config: Option<TextFile>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CapabilityRootsDiscoverParams {
    roots: Vec<CapabilityRoot>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CapabilityRoot {
    id: String,
    path: String,
    #[serde(default)]
    sandbox: Option<CodexPolicy>,
}

/// One discovery per root, in the order asked.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CapabilityRootsDiscoverResult {
    roots: Vec<CapabilityRootDiscovery>,
}

/// What a root holds, or why it failed to load.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CapabilityRootDiscovery {
    id: String,
    path: String,
    #[serde(default)]
    plugin: Option<PluginFiles>,
    #[serde(default)]
    skills: Vec<SkillFiles>,
    #[serde(default)]
    namespace_manifests: Vec<TextFile>,
    #[serde(default)]
    warnings: Vec<String>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SkillFiles {
    instructions: TextFile,
    #[serde(default)]
    metadata: Option<TextFile>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct HttpRequestParams {
    method: String,
    url: String,
    #[serde(default)]
    headers: Vec<HttpHeader>,
    #[serde(default, rename = "bodyBase64")]
    body: Option<Base64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timeout_ms: Option<u64>,
    #[serde(default)]
    redirect_policy: RedirectPolicy,
    /// Unique on the connection until the response's last body delta.
    request_id: String,
    /// Answer once the headers arrive, and send the body as `http/request/bodyDelta`.
    #[serde(default)]
    stream_response: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum RedirectPolicy {
    #[default]
    Follow,
    Stop,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HttpHeader {
    name: String,
    value: String,
    /// The environment variable the value comes from, on the exec-server's side.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value_env_var: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HttpRequestResult {
    status: u16,
    headers: Vec<HttpHeader>,
    #[serde(rename = "bodyBase64")]
    body: Base64,
}

impl CodexRequest {
    /// The answer to this request in `answer`, a JSON-RPC response's `result` or `error`, as
    /// this request's method returns it.
    ///
    /// # Errors
    /// `answer` is neither, or its result isn't what the method returns.
    pub(super) fn answer(&self, answer: Value) -> serde_json::Result<CodexAnswer> {
        #[derive(Deserialize)]
        #[serde(rename_all = "lowercase", deny_unknown_fields)]
        enum Answer {
            Result(Value),
            Error(RpcError),
        }

        let result = match serde_json::from_value(answer)? {
            Answer::Error(error) => return Ok(CodexAnswer::Error(error)),
            Answer::Result(result) => result,
        };
        Ok(CodexAnswer::Result(Box::new(match self {
            Self::Initialize(_) => CodexResult::Initialize(serde_json::from_value(result)?),
            Self::EnvironmentInfo(()) => {
                CodexResult::EnvironmentInfo(serde_json::from_value(result)?)
            }
            Self::EnvironmentStatus(()) => {
                CodexResult::EnvironmentStatus(serde_json::from_value(result)?)
            }
            Self::EnvironmentConfigRead(_) => {
                CodexResult::EnvironmentConfigRead(serde_json::from_value(result)?)
            }
            Self::ProcessStart(_) => CodexResult::ProcessStart(serde_json::from_value(result)?),
            Self::ProcessRead(_) => CodexResult::ProcessRead(serde_json::from_value(result)?),
            Self::ProcessWrite(_) => CodexResult::ProcessWrite(serde_json::from_value(result)?),
            Self::ProcessTerminate(_) => {
                CodexResult::ProcessTerminate(serde_json::from_value(result)?)
            }
            Self::FsReadFile(_) => CodexResult::FsReadFile(serde_json::from_value(result)?),
            Self::FsOpen(_) => CodexResult::FsOpen(serde_json::from_value(result)?),
            Self::FsReadBlock(_) => CodexResult::FsReadBlock(serde_json::from_value(result)?),
            Self::FsGetMetadata(_) => CodexResult::FsGetMetadata(serde_json::from_value(result)?),
            Self::FsCanonicalize(_) => CodexResult::FsCanonicalize(serde_json::from_value(result)?),
            Self::FsReadDirectory(_) => {
                CodexResult::FsReadDirectory(serde_json::from_value(result)?)
            }
            Self::FsWalk(_) => CodexResult::FsWalk(serde_json::from_value(result)?),
            Self::CapabilitiesDiscover(_) => {
                CodexResult::CapabilitiesDiscover(serde_json::from_value(result)?)
            }
            Self::CapabilityRootsDiscover(_) => {
                CodexResult::CapabilityRootsDiscover(serde_json::from_value(result)?)
            }
            Self::HttpRequest(_) => CodexResult::HttpRequest(serde_json::from_value(result)?),
            Self::ProcessSignal(_)
            | Self::FsWriteBlock(_)
            | Self::FsClose(_)
            | Self::FsWriteFile(_)
            | Self::FsCreateDirectory(_)
            | Self::FsRemove(_)
            | Self::FsCopy(_) => CodexResult::Empty(serde_json::from_value(result)?),
        })))
    }
}

impl ProcessReadResult {
    /// The notifications Codex's server would have pushed for what this read of `process_id`,
    /// made after `last_seq`, returned, in sequence order. A read's chunks carry their numbers,
    /// and its close is numbered `nextSeq - 1`, but its exit isn't numbered: it takes the one
    /// number left between them. When more than one is left, some output is no longer retained,
    /// and the exit isn't pushed, so that Codex reads the process itself and fails it.
    pub(super) fn notifications(
        &self,
        process_id: &str,
        last_seq: u64,
        exit_pushed: bool,
    ) -> Vec<ProcessNotification> {
        let target_seq = self.next_seq.saturating_sub(1);
        let mut unnumbered: BTreeSet<u64> = (last_seq + 1..=target_seq).collect();
        let mut notifications = Vec::new();
        for chunk in self.chunks.iter().filter(|chunk| chunk.seq > last_seq) {
            unnumbered.remove(&chunk.seq);
            notifications.push(ProcessNotification::Output(ProcessOutputNotification {
                process_id: process_id.to_owned(),
                seq: chunk.seq,
                stream: chunk.stream,
                chunk: chunk.chunk.clone(),
            }));
        }
        if self.closed && unnumbered.remove(&target_seq) {
            notifications.push(ProcessNotification::Closed(ProcessClosedNotification {
                process_id: process_id.to_owned(),
                seq: target_seq,
            }));
        }
        if let (true, false, Some(exit_code), [seq]) = (
            self.exited,
            exit_pushed,
            self.exit_code,
            &unnumbered.into_iter().collect::<Vec<_>>()[..],
        ) {
            notifications.push(ProcessNotification::Exited(ProcessExitedNotification {
                process_id: process_id.to_owned(),
                seq: *seq,
                exit_code,
                sandbox_denied: Some(self.sandbox_denied),
            }));
        }
        notifications.sort_by_key(ProcessNotification::seq);
        notifications
    }
}

impl ProcessNotification {
    /// Where the notification falls in its process's sequence.
    fn seq(&self) -> u64 {
        match self {
            Self::Output(output) => output.seq,
            Self::Exited(exited) => exited.seq,
            Self::Closed(closed) => closed.seq,
        }
    }
}

impl Serialize for Base64 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Base64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        STANDARD
            .decode(encoded)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}
