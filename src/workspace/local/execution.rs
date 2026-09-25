use std::{path::Path, time::Duration};

use anyhow::{Context, Result, ensure};

use crate::tools::{FileOffset, ToolOutput, WorkspaceOperation};
use crate::workspace::{GUEST_WORKSPACE, Vm};

pub(super) struct Command {
    command: String,
    input: String,
    timeout: Option<Duration>,
}

pub(super) async fn execute(vm: &impl Vm, operation: WorkspaceOperation) -> Result<ToolOutput> {
    let is_shell = matches!(&operation, WorkspaceOperation::Shell(_));
    let command = prepare(operation)?;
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

pub(super) fn prepare(operation: WorkspaceOperation) -> Result<Command> {
    let prepared = match operation {
        WorkspaceOperation::Shell(shell) => {
            let cwd = guest_path(
                shell
                    .options
                    .cwd
                    .as_deref()
                    .unwrap_or(Path::new(GUEST_WORKSPACE)),
            )?;
            let mut environment = String::new();
            for (name, value) in shell.options.env {
                ensure!(
                    !name.is_empty()
                        && name.bytes().enumerate().all(|(i, c)| {
                            c == b'_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit())
                        }),
                    "Invalid environment variable name: {name}"
                );
                environment.push_str(&format!("{name}={} ", quote(&value)?));
            }

            Command {
                command: format!("cd {cwd} && {environment}sh -c {}", quote(&shell.command)?),
                input: String::new(),
                timeout: shell.options.timeout,
            }
        }
        WorkspaceOperation::ReadFile(read) => {
            let path = guest_path(&read.path)?;
            let command = match read.options.offset {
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
            };
            Command {
                command,
                input: String::new(),
                timeout: None,
            }
        }
        WorkspaceOperation::WriteFile(write) => {
            let path = guest_path(&write.path)?;
            let redirect = if write.options.append { ">>" } else { ">" };
            let parents = if write.options.create_parents {
                let absolute = Path::new(GUEST_WORKSPACE).join(&write.path);
                let parent = absolute.parent().context("File path has no parent")?;
                format!("mkdir -p {} && ", guest_path(parent)?)
            } else {
                String::new()
            };

            Command {
                command: format!("{parents}cat {redirect} {path}"),
                input: write.content,
                timeout: None,
            }
        }
    };

    Ok(prepared)
}

fn guest_path(path: &Path) -> Result<String> {
    let absolute = Path::new(GUEST_WORKSPACE).join(path);
    quote(absolute.to_str().context("Guest path must be UTF-8")?)
}

fn quote(text: &str) -> Result<String> {
    ensure!(!text.contains('\0'), "Shell arguments cannot contain NUL");
    Ok(format!("'{}'", text.replace('\'', "'\\''")))
}

#[cfg(test)]
#[path = "../../../tests/autogen/workspace_execution.rs"]
mod tests;
