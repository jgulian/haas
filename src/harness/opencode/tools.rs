//! OpenCode's built-in tools as HaaS runs them: `bash`, `glob` and `grep` become one workspace call
//! whose result is formatted back into OpenCode 1.18.30's exact output, `read`, `write`, `edit` and
//! `apply_patch` run as one call to their Python port (`files.py`), a `read` of an image copies it
//! into the file store to attach it, and `question` goes to the client as it is. Used by the
//! OpenCode harness; start at [`plan`].
//!
//! # Deviations
//! - A `read` is an image read by its file's extension alone, where OpenCode also sniffs the
//!   file's first bytes, so an image with another extension fails as a binary file.
//! - An image read attaches no instruction files, so its metadata's `loaded` is empty, and a
//!   missing image's `File not found` suggests no similar names.
//! - An image read of a directory fails as reading a directory does, where OpenCode lists it, and
//!   one of a FIFO or device fails as reading a socket does, where OpenCode waits or reads
//!   forever.
//! - An image is downscaled to OpenCode's 2000 pixels a side as Codex resizes images, not with
//!   OpenCode's resizer, and OpenCode's 5 MB cap on its encoded size is not applied.

#[cfg(test)]
mod tests;

use codex_utils_image::{PromptImageMode, PromptImageResizeLimits};
use serde_json::{Value, json};

use crate::{
    harness::image::Image,
    tools::{AfterExit, AgentRequest, CommandResult, FileError, ShellRequest, WorkspaceTool},
};

/// OpenCode's `bash` default timeout, in milliseconds.
const DEFAULT_TIMEOUT_MS: u64 = 2 * 60 * 1000;
/// OpenCode's output limits for `bash`.
const MAX_LINES: usize = 2000;
const MAX_BYTES: usize = 50 * 1024;
const MAX_METADATA_LENGTH: usize = 30_000;
const SEARCH_LIMIT: usize = 100;
const MAX_RECORD_BYTES: usize = 1024 * 1024;
/// Where `bash` saves a truncated command's full output inside the workspace.
const TRUNCATION_DIR: &str = "/tmp/opencode/tool-output";
/// OpenCode's file tools, ported to Python so each call runs in one workspace call.
const FILES: &str = include_str!("files.py");
/// The extensions of the images `read` attaches: OpenCode's `SUPPORTED_IMAGE_MIMES`.
const IMAGE_EXTENSIONS: &[&str] = &["png", "jpg", "jpeg", "gif", "webp"];
/// OpenCode's image limits (`image.ts`): at most 2000 pixels a side.
pub(super) const IMAGE_MODE: PromptImageMode =
    PromptImageMode::ResizeWithLimits(PromptImageResizeLimits {
        max_dimension: 2000,
        max_patches: usize::MAX,
    });
const IMAGE_READ: &str = "Image read successfully";

/// Runs the command with its output written to `$2`, then prints that file and removes it
/// unless OpenCode would cut the output (more than 2000 lines or 50 KB). A file rather than a
/// pipe lets the call end when the command exits even if a background job, such as `cmd &`,
/// still holds the output open; what that job prints afterwards is lost, as in OpenCode. The
/// timeout's SIGTERM also prints what the command wrote so far, without bash's notice that it
/// terminated the command.
const BASH: &str = r#"file=$2
mkdir -p "$(dirname "$file")"
show() {
  cat "$file"
  if [ "$(wc -l < "$file")" -lt 2000 ] && [ "$(wc -c < "$file")" -le 51200 ]; then rm -f "$file"; fi
}
trap show EXIT
trap 'exit 143' TERM
{ bash -c "$1" > "$file" 2>&1; } 2>/dev/null"#;
/// Lists files as OpenCode's `glob` does. The first line says whether `$1` is a directory (`D`),
/// a file (`F`) or missing (`M`); ripgrep's exit code and error output follow its results.
const GLOB: &str = r#"if [ -f "$1" ]; then echo "__haas__ F"; exit 0; fi
cd "$1" 2>/dev/null || { echo "__haas__ M"; exit 0; }
echo "__haas__ D"
err=$(mktemp)
rg --no-config --files "--glob=$2" '--glob=!**/.git/**' . 2>"$err"
printf '\n__haas_exit__ %s\n' "$?"
cat "$err"; rm -f "$err""#;
/// Searches as OpenCode's `grep` does, from `$1` or, for a file, its directory; the same framing
/// as `GLOB`.
const GREP: &str = r#"if [ -d "$1" ]; then kind=D; else kind=F; fi
if [ "$kind" = D ]; then cd "$1"; else cd "$(dirname "$1")" 2>/dev/null; fi || { echo "__haas__ M"; exit 0; }
echo "__haas__ $kind"
include=(); [ -n "$3" ] && include=("--glob=$3")
err=$(mktemp)
rg --no-config --json --hidden --no-messages "${include[@]}" '--glob=!**/.git/**' -- "$2" . 2>"$err"
printf '\n__haas_exit__ %s\n' "$?"
cat "$err"; rm -f "$err""#;

/// How a deferred call ended.
pub(super) enum CallOutcome {
    Completed {
        output: String,
        title: String,
        metadata: Value,
        /// An image read's image, attached for the model.
        attachment: Option<Image>,
    },
    Failed(String),
    /// Scratched by an interrupt.
    Aborted,
}

/// Where a session's tools act: the workspace directory and its Git root, if any, and the
/// instruction files earlier reads attached.
pub(super) struct Place<'a> {
    pub(super) directory: &'a str,
    pub(super) worktree: &'a str,
    pub(super) loaded: Vec<String>,
}

/// How HaaS answers one native call.
pub(super) enum Plan {
    /// Answered without leaving the harness.
    Done(CallOutcome),
    /// One workspace call; `context` is what formatting needs besides its result.
    Workspace {
        request: WorkspaceTool,
        context: Value,
    },
    /// The native call goes to the client, whose answer is the call's output.
    Client,
    /// A subagent request, which `task` follows with a wait (see the `task` module); `context`
    /// is what formatting needs besides the child's status.
    Agent {
        request: AgentRequest,
        context: Value,
    },
}

/// How HaaS runs `tool` called with `input`, or `None` for a tool it does not translate.
pub(super) fn plan(tool: &str, call_id: &str, input: &Value, place: &Place) -> Option<Plan> {
    let plan = match tool {
        "bash" => bash(call_id, input, place),
        "read" if is_image(str_field(input, "filePath")) => {
            let path = resolve(place.directory, str_field(input, "filePath"));
            Plan::Workspace {
                request: WorkspaceTool::ReadFile { path },
                context: json!({}),
            }
        }
        "read" | "write" | "edit" | "apply_patch" => files(tool, input, place),
        "glob" => {
            let search = input["path"].as_str().unwrap_or(place.directory);
            let search = resolve(place.directory, search);
            let argv = [GLOB, "bash", &search, str_field(input, "pattern")];
            shell(argv, place, json!({ "search": search }))
        }
        "grep" => grep(input, place),
        "question" => Plan::Client,
        _ => return None,
    };
    Some(plan)
}

/// The call's outcome from its workspace result.
pub(super) fn finish(
    tool: &str,
    input: &Value,
    context: &Value,
    result: Result<CommandResult, String>,
    place: &Place,
) -> CallOutcome {
    let result = match result {
        Ok(result) => result,
        Err(error) => return CallOutcome::Failed(error),
    };
    match tool {
        "bash" => finish_bash(input, context, result),
        "glob" => finish_glob(context, result, place),
        "grep" => finish_grep(input, context, result),
        _ => finish_files(tool, input, result, place),
    }
}

/// An image read's outcome, as OpenCode's `read` and its processor give it: the image attached,
/// or, for a file that isn't one, a note that it was left out.
pub(super) fn finish_image(
    input: &Value,
    image: Result<Image, &str>,
    place: &Place,
) -> CallOutcome {
    let path = resolve(place.directory, str_field(input, "filePath"));
    let (output, attachment) = match image {
        Ok(image) => (IMAGE_READ.to_owned(), Some(image)),
        Err(_) => (
            format!(
                "{IMAGE_READ}\n\n[1 image omitted: could not be resized below the image size limit.]"
            ),
            None,
        ),
    };
    CallOutcome::Completed {
        output,
        title: relative(place.worktree, &path),
        metadata: json!({ "preview": IMAGE_READ, "truncated": false, "loaded": [] }),
        attachment,
    }
}

/// A refused image read's outcome, failing as OpenCode's `read` fails: `File not found` for a
/// missing path, and otherwise the message of the Effect file system call that failed, `stat`
/// while finding the path and `open` once found, tagged as Effect tags its errno.
pub(super) fn refuse_image(input: &Value, refused: FileError, place: &Place) -> CallOutcome {
    let path = resolve(place.directory, str_field(input, "filePath"));
    let (tag, method) = match refused {
        FileError::Missing => return CallOutcome::Failed(format!("File not found: {path}")),
        FileError::NotDirectory | FileError::SymlinkLoop => ("BadResource", "stat"),
        FileError::NameTooLong => ("Unknown", "stat"),
        FileError::SearchDenied => ("PermissionDenied", "stat"),
        FileError::PermissionDenied => ("PermissionDenied", "open"),
        FileError::NotPermitted => ("Unknown", "open"),
        FileError::IsDirectory => ("BadResource", "readFile"),
        FileError::NotRegularFile => ("Unknown", "readFile"),
        FileError::NoSpace | FileError::ReadOnly => {
            panic!("A read is never refused for a full or read-only disk")
        }
    };

    CallOutcome::Failed(format!("{tag}: FileSystem.{method} ({path})"))
}

fn is_image(path: &str) -> bool {
    let extension = path.rsplit_once('.').map(|(_, extension)| extension);
    extension.is_some_and(|extension| {
        IMAGE_EXTENSIONS.contains(&extension.to_ascii_lowercase().as_str())
    })
}

/// One of the file tools, as one run of `files.py` with the call on its standard input.
fn files(tool: &str, input: &Value, place: &Place) -> Plan {
    let request = json!({
        "tool": tool,
        "args": input,
        "directory": place.directory,
        "worktree": place.worktree,
        "loaded": place.loaded,
    });
    Plan::Workspace {
        request: WorkspaceTool::Shell(ShellRequest {
            argv: ["python3", "-c", FILES].map(str::to_owned).to_vec(),
            workdir: place.directory.to_owned(),
            stdin: Some(request.to_string()),
            tty: false,
            yield_time_ms: None,
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        }),
        context: json!({}),
    }
}

/// A file tool's outcome from the answer `files.py` printed. The title names the file, except for
/// `apply_patch`, whose title is its output.
fn finish_files(tool: &str, input: &Value, result: CommandResult, place: &Place) -> CallOutcome {
    let Ok(answer) = serde_json::from_str::<Value>(&result.output) else {
        return CallOutcome::Failed(result.output);
    };
    if let Some(error) = answer["error"].as_str() {
        return CallOutcome::Failed(error.to_owned());
    }
    let output = str_field(&answer, "output").to_owned();
    let title = if tool == "apply_patch" {
        output.clone()
    } else {
        let path = str_field(input, "filePath");
        relative(place.worktree, &resolve(place.directory, path))
    };
    CallOutcome::Completed {
        output,
        title,
        metadata: answer["metadata"].clone(),
        attachment: None,
    }
}

fn bash(call_id: &str, input: &Value, place: &Place) -> Plan {
    let timeout = &input["timeout"];
    if timeout.as_f64().is_some_and(|timeout| timeout < 0.0) {
        return Plan::Done(CallOutcome::Failed(format!(
            "Invalid timeout value: {timeout}. Timeout must be a positive number."
        )));
    }
    let timeout_ms = timeout.as_f64().map_or(DEFAULT_TIMEOUT_MS, |ms| ms as u64);
    let workdir = match input["workdir"].as_str().filter(|dir| !dir.is_empty()) {
        Some(dir) => resolve(place.directory, dir),
        None => place.directory.to_owned(),
    };
    let file = format!("{TRUNCATION_DIR}/tool_{call_id}");
    Plan::Workspace {
        request: WorkspaceTool::Shell(ShellRequest {
            argv: [
                "bash",
                "-c",
                BASH,
                "bash",
                str_field(input, "command"),
                &file,
            ]
            .map(str::to_owned)
            .to_vec(),
            workdir,
            stdin: None,
            tty: false,
            yield_time_ms: None,
            // OpenCode kills the command 100 ms after its timeout.
            timeout_ms: Some(timeout_ms + 100),
            after_exit: AfterExit::KillGroupOnFailure,
        }),
        context: json!({ "timeout_ms": timeout_ms, "file": file }),
    }
}

fn finish_bash(input: &Value, context: &Value, result: CommandResult) -> CallOutcome {
    let raw = result.output;
    let (tail, cut) = tail(&raw, MAX_LINES, MAX_BYTES);
    let file = str_field(context, "file");
    let mut output = if tail.is_empty() {
        "(no output)".to_owned()
    } else {
        tail
    };
    if cut {
        output = format!("...output truncated...\n\nFull output saved to: {file}\n\n{output}");
    }
    if result.timed_out {
        let timeout = input
            .get("timeout")
            .filter(|timeout| timeout.is_number())
            .map_or(context["timeout_ms"].to_string(), Value::to_string);
        output.push_str(&format!(
            "\n\n<shell_metadata>\nshell tool terminated command after exceeding timeout \
             {timeout} ms. If this command is expected to take longer and is not waiting for \
             interactive input, retry with a larger timeout value in milliseconds.\n\
             </shell_metadata>"
        ));
    }
    let mut metadata = json!({
        "output": preview(if raw.is_empty() { &output } else { &raw }),
        "exit": result.exit_code,
        "truncated": cut,
    });
    if cut {
        metadata["outputPath"] = json!(file);
    }
    CallOutcome::Completed {
        title: str_field(input, "command").to_owned(),
        output,
        metadata,
        attachment: None,
    }
}

fn grep(input: &Value, place: &Place) -> Plan {
    let pattern = str_field(input, "pattern");
    if pattern.is_empty() {
        return Plan::Done(CallOutcome::Failed("pattern is required".into()));
    }
    let requested = input["path"].as_str().unwrap_or(place.directory);
    let requested = if requested.starts_with('/') {
        requested.to_owned()
    } else {
        resolve(place.directory, input["path"].as_str().unwrap_or("."))
    };
    let include = input["include"].as_str().unwrap_or_default();
    let argv = [GREP, "bash", &requested, pattern, include];
    shell(argv, place, json!({ "requested": requested }))
}

/// ripgrep's framed output: the kind line, its standard output lines, exit code and error text.
struct Ripgrep<'a> {
    kind: &'a str,
    lines: Vec<&'a str>,
    code: i32,
    stderr: &'a str,
}

impl<'a> Ripgrep<'a> {
    fn parse(output: &'a str) -> Option<Self> {
        let (head, rest) = output.split_once('\n').unwrap_or((output, ""));
        let kind = head.strip_prefix("__haas__ ")?;
        let (lines, code, stderr) = match rest.rsplit_once("\n__haas_exit__ ") {
            Some((lines, tail)) => {
                let (code, stderr) = tail.split_once('\n').unwrap_or((tail, ""));
                (lines, code.trim().parse().ok()?, stderr)
            }
            None => ("", 0, ""),
        };
        let lines = lines.lines().filter(|line| !line.is_empty()).collect();
        Some(Self {
            kind,
            lines,
            code,
            stderr,
        })
    }

    /// OpenCode's handling of ripgrep's exit code, `invalid` naming a pattern error.
    fn failure(&self, invalid_pattern: bool) -> Option<String> {
        let stderr = self.stderr.trim();
        let invalid =
            stderr.contains("regex parse error") || stderr.contains("error parsing regex");
        if invalid_pattern && self.code == 2 && invalid {
            return Some(stderr.to_owned());
        }
        if self.code > 2 {
            return Some(if stderr.is_empty() {
                format!("ripgrep failed with code {}", self.code)
            } else {
                stderr.to_owned()
            });
        }
        None
    }
}

fn finish_glob(context: &Value, result: CommandResult, place: &Place) -> CallOutcome {
    let search = str_field(context, "search");
    let Some(rg) = Ripgrep::parse(&result.output) else {
        return CallOutcome::Failed(result.output);
    };
    match rg.kind {
        "F" => return CallOutcome::Failed(format!("glob path must be a directory: {search}")),
        "M" => return CallOutcome::Failed("ripgrep execution failed".into()),
        _ => {}
    }
    // ripgrep stops after one result past the limit, before its exit code matters.
    let past_limit = rg.lines.len() > SEARCH_LIMIT;
    if !past_limit && let Some(error) = rg.failure(false) {
        return CallOutcome::Failed(error);
    }
    let files: Vec<String> = if rg.code == 1 && !past_limit {
        Vec::new()
    } else {
        rg.lines
            .iter()
            .take(SEARCH_LIMIT)
            .map(|line| {
                let relative = line.trim_start_matches("./").trim_start_matches('/');
                resolve(search, relative)
            })
            .collect()
    };
    let truncated = files.len() == SEARCH_LIMIT;
    let mut output = Vec::new();
    if files.is_empty() {
        output.push("No files found".to_owned());
    } else {
        output.extend(files.iter().cloned());
        if truncated {
            output.push(String::new());
            output.push(format!(
                "(Results are truncated: showing first {SEARCH_LIMIT} results. Consider using \
                 a more specific path or pattern.)"
            ));
        }
    }
    CallOutcome::Completed {
        output: output.join("\n"),
        title: relative(place.worktree, search),
        metadata: json!({ "count": files.len(), "truncated": truncated }),
        attachment: None,
    }
}

fn finish_grep(input: &Value, context: &Value, result: CommandResult) -> CallOutcome {
    let pattern = str_field(input, "pattern");
    let requested = str_field(context, "requested");
    let Some(rg) = Ripgrep::parse(&result.output) else {
        return CallOutcome::Failed(result.output);
    };
    if rg.kind == "M" {
        return CallOutcome::Failed("ripgrep execution failed".into());
    }
    let base = if rg.kind == "D" {
        requested.to_owned()
    } else {
        parent(requested)
    };
    let mut rows = Vec::new();
    for line in &rg.lines {
        if line.len() > MAX_RECORD_BYTES {
            return CallOutcome::Failed(format!(
                "Ripgrep JSON record exceeded {MAX_RECORD_BYTES} bytes"
            ));
        }
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            return CallOutcome::Failed("Invalid ripgrep JSON output".into());
        };
        if record["type"] != "match" {
            continue;
        }
        let data = &record["data"];
        let path = str_field(&data["path"], "text");
        let path = path.trim_start_matches("./").trim_start_matches('/');
        let text = str_field(&data["lines"], "text");
        let text = if text.chars().count() > 2000 {
            format!("{}...", text.chars().take(2000).collect::<String>())
        } else {
            text.to_owned()
        };
        rows.push((resolve(&base, path), data["line_number"].clone(), text));
        if rows.len() > SEARCH_LIMIT {
            break;
        }
    }
    // ripgrep stops after one result past the limit, before its exit code matters.
    if rows.len() <= SEARCH_LIMIT {
        if let Some(error) = rg.failure(true) {
            return CallOutcome::Failed(error);
        }
        if rg.code == 1 {
            rows.clear();
        }
    }
    rows.truncate(SEARCH_LIMIT);
    if rows.is_empty() {
        return CallOutcome::Completed {
            output: "No files found".into(),
            title: pattern.to_owned(),
            metadata: json!({ "matches": 0, "truncated": false }),
            attachment: None,
        };
    }
    let truncated = rows.len() == SEARCH_LIMIT;
    let more = if truncated {
        " (more matches available)"
    } else {
        ""
    };
    let mut output = vec![format!("Found {} matches{more}", rows.len())];
    let mut current = "";
    for (path, line, text) in &rows {
        if current != path {
            if !current.is_empty() {
                output.push(String::new());
            }
            current = path;
            output.push(format!("{path}:"));
        }
        output.push(format!("  Line {line}: {text}"));
    }
    if truncated {
        output.push(String::new());
        output.push("(Results truncated. Consider using a more specific path or pattern.)".into());
    }
    CallOutcome::Completed {
        output: output.join("\n"),
        title: pattern.to_owned(),
        metadata: json!({ "matches": rows.len(), "truncated": truncated }),
        attachment: None,
    }
}

fn shell<const N: usize>(argv: [&str; N], place: &Place, context: Value) -> Plan {
    let mut command = vec!["bash".to_owned(), "-c".to_owned()];
    command.extend(argv.map(str::to_owned));
    Plan::Workspace {
        request: WorkspaceTool::Shell(ShellRequest {
            argv: command,
            workdir: place.directory.to_owned(),
            stdin: None,
            tty: false,
            yield_time_ms: None,
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        }),
        context,
    }
}

fn str_field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

/// The last `max_lines` lines within `max_bytes`, as OpenCode's `bash` keeps them, and whether
/// anything was cut.
fn tail(text: &str, max_lines: usize, max_bytes: usize) -> (String, bool) {
    let lines: Vec<&str> = text.split('\n').collect();
    if lines.len() <= max_lines && text.len() <= max_bytes {
        return (text.to_owned(), false);
    }
    let mut out: Vec<&str> = Vec::new();
    let mut bytes = 0;
    for line in lines.iter().rev() {
        if out.len() >= max_lines {
            break;
        }
        let size = line.len() + usize::from(!out.is_empty());
        if bytes + size > max_bytes {
            if out.is_empty() {
                let mut start = line.len().saturating_sub(max_bytes);
                while !line.is_char_boundary(start) {
                    start += 1;
                }
                out.push(&line[start..]);
            }
            break;
        }
        out.push(line);
        bytes += size;
    }
    out.reverse();
    (out.join("\n"), true)
}

fn preview(text: &str) -> String {
    let count = text.chars().count();
    if count <= MAX_METADATA_LENGTH {
        return text.to_owned();
    }
    let kept: String = text.chars().skip(count - MAX_METADATA_LENGTH).collect();
    format!("...\n\n{kept}")
}

/// Node's `path.resolve(base, path)` for POSIX paths, which is also `path.join` for an absolute
/// `base` and a relative `path`.
fn resolve(base: &str, path: &str) -> String {
    if path.starts_with('/') {
        normalize(path)
    } else {
        normalize(&format!("{base}/{path}"))
    }
}

fn normalize(path: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    format!("/{}", parts.join("/"))
}

fn parent(path: &str) -> String {
    match path.rsplit_once('/') {
        Some(("", _)) | None => "/".to_owned(),
        Some((parent, _)) => parent.to_owned(),
    }
}

/// Node's `path.relative(from, to)` for absolute POSIX paths.
fn relative(from: &str, to: &str) -> String {
    let from = normalize(from);
    let to = normalize(to);
    let from: Vec<&str> = from.split('/').filter(|part| !part.is_empty()).collect();
    let to: Vec<&str> = to.split('/').filter(|part| !part.is_empty()).collect();
    let common = from.iter().zip(&to).take_while(|(a, b)| a == b).count();
    let mut parts = vec![".."; from.len() - common];
    parts.extend(&to[common..]);
    parts.join("/")
}
