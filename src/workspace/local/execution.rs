use std::{path::Path, time::Duration};

use anyhow::{Context, Result, ensure};

use crate::tools::{FileOffset, ToolCall, ToolOutput};
use crate::workspace::vm::Vm;

pub(super) struct Command {
    pub command: String,
    pub input: String,
    pub timeout: Option<Duration>,
}

pub(super) async fn execute(vm: &impl Vm, tool: ToolCall) -> Result<ToolOutput> {
    if matches!(tool, ToolCall::Noop) {
        return Ok(ToolOutput {
            output: String::new(),
            exit_code: None,
        });
    }

    let is_shell = matches!(&tool, ToolCall::Bash(_));
    let command = prepare(tool)?;
    let result = vm
        .exec_with_input(&command.command, command.input.as_bytes(), command.timeout)
        .await?;

    if !is_shell {
        ensure!(
            result.success(),
            "File operation failed (exit {}): {}",
            result.exit_code,
            result.stderr
        );
    }

    Ok(ToolOutput {
        output: format!("{}{}", result.stdout, result.stderr),
        exit_code: Some(result.exit_code),
    })
}

pub(super) fn prepare(tool: ToolCall) -> Result<Command> {
    let mut prepared = Command {
        command: String::new(),
        input: String::new(),
        timeout: None,
    };

    prepared.command = match tool {
        ToolCall::Noop => anyhow::bail!("Noop has no guest command"),
        ToolCall::SubAgent(_) => anyhow::bail!("Haas subagent execution is not implemented"),
        ToolCall::Bash(bash) => {
            let cwd = guest_path(
                bash.options
                    .cwd
                    .as_deref()
                    .unwrap_or(Path::new("/workspace")),
            )?;
            let mut environment = String::new();
            for (name, value) in bash.options.env {
                ensure!(
                    !name.is_empty()
                        && name.bytes().enumerate().all(|(i, c)| {
                            c == b'_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit())
                        }),
                    "Invalid environment variable name: {name}"
                );
                environment.push_str(&format!("{name}={} ", quote(&value)?));
            }

            prepared.timeout = bash.options.timeout;
            format!("cd {cwd} && {environment}sh -c {}", quote(&bash.command)?)
        }
        ToolCall::ReadFile(read) => {
            let path = guest_path(&read.path)?;
            match read.options.offset {
                FileOffset::End(offset) => {
                    let count = if offset < 0 && read.options.limit != Some(0) {
                        offset.unsigned_abs()
                    } else {
                        0
                    };
                    match read.options.limit {
                        Some(limit) if limit > 0 && limit < count => {
                            // Open the file outside the pipeline so open failures propagate.
                            format!("{{ tail -n {count} | head -n {limit}; }} < {path}")
                        }
                        _ => format!("tail -n {count} < {path}"),
                    }
                }
                FileOffset::Start(0) if read.options.limit.is_none() => {
                    format!("cat < {path}")
                }
                FileOffset::Start(offset) => {
                    let start = offset.checked_add(1).context("Read offset is too large")?;
                    let range = match read.options.limit {
                        Some(0) => String::new(),
                        Some(limit) => {
                            let end = offset
                                .checked_add(limit)
                                .context("Read range is too large")?;
                            format!("{start},{end}p")
                        }
                        None => format!("{start},$p"),
                    };
                    format!("sed -n '{}' < {path}", range)
                }
            }
        }
        ToolCall::WriteFile(write) => {
            let path = guest_path(&write.path)?;
            let redirect = if write.options.append { ">>" } else { ">" };
            let parents = if write.options.create_parents {
                let absolute = Path::new("/workspace").join(&write.path);
                let parent = absolute.parent().context("File path has no parent")?;
                format!("mkdir -p {} && ", guest_path(parent)?)
            } else {
                String::new()
            };

            prepared.input = write.content;
            format!("{parents}cat {redirect} {path}")
        }
    };

    Ok(prepared)
}

fn guest_path(path: &Path) -> Result<String> {
    let absolute = Path::new("/workspace").join(path);
    quote(absolute.to_str().context("Guest path must be UTF-8")?)
}

fn quote(text: &str) -> Result<String> {
    ensure!(!text.contains('\0'), "Shell arguments cannot contain NUL");
    Ok(format!("'{}'", text.replace('\'', "'\\''")))
}

#[cfg(test)]
#[path = "../../../tests/autogen/workspace_execution.rs"]
mod tests;
