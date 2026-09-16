use std::{collections::BTreeMap, io::Write, process::Stdio};

use super::*;
use crate::tools::{
    Bash, ReadFile, WriteFile, bash::BashOptions, read_file::ReadFileOptions,
    write_file::WriteFileOptions,
};

fn run(tool: ToolCall) -> Result<std::process::Output> {
    let prepared = prepare(tool)?;
    let mut child = std::process::Command::new("sh")
        .args(["-c", &prepared.command])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(prepared.input.as_bytes())?;
    Ok(child.wait_with_output()?)
}

#[test]
fn files_preserve_content_and_quote_paths() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("a ' $(false)").join("-file; false");
    let content = "first\n' $(exit 99)\nEOF\nlast without newline\0";
    let result = run(ToolCall::WriteFile(WriteFile {
        path: path.clone(),
        content: content.into(),
        options: WriteFileOptions {
            create_parents: true,
            append: false,
        },
    }))?;
    assert!(result.status.success());
    assert_eq!(std::fs::read(&path)?, content.as_bytes());

    let result = run(ToolCall::ReadFile(ReadFile {
        path: path.clone(),
        options: ReadFileOptions {
            offset: 1,
            limit: Some(2),
        },
    }))?;
    assert!(result.status.success());
    assert_eq!(result.stdout, b"' $(exit 99)\nEOF\n");

    let result = run(ToolCall::ReadFile(ReadFile {
        path: path.clone(),
        options: ReadFileOptions {
            offset: 0,
            limit: Some(0),
        },
    }))?;
    assert!(result.status.success());
    assert!(result.stdout.is_empty());

    run(ToolCall::WriteFile(WriteFile {
        path: path.clone(),
        content: "appended".into(),
        options: WriteFileOptions {
            append: true,
            create_parents: false,
        },
    }))?;
    assert_eq!(
        std::fs::read_to_string(&path)?,
        format!("{content}appended")
    );

    run(ToolCall::WriteFile(WriteFile {
        path: path.clone(),
        content: String::new(),
        options: Default::default(),
    }))?;
    assert_eq!(std::fs::metadata(&path)?.len(), 0);
    Ok(())
}

#[test]
fn shell_uses_cwd_env_and_preserves_exit_status() -> Result<()> {
    let root = tempfile::tempdir()?;
    let result = run(ToolCall::Bash(Bash {
        command: "printf '%s' \"$VALUE\"; pwd >&2; exit 7".into(),
        options: BashOptions {
            cwd: Some(root.path().to_owned()),
            env: BTreeMap::from([("VALUE".into(), "' $(exit 99)".into())]),
            timeout: Some(Duration::from_secs(1)),
        },
    }))?;
    assert_eq!(result.status.code(), Some(7));
    assert_eq!(result.stdout, b"' $(exit 99)");
    assert_eq!(
        String::from_utf8(result.stderr)?.trim(),
        root.path().to_str().unwrap()
    );

    assert!(
        prepare(ToolCall::Bash(Bash {
            command: "true".into(),
            options: BashOptions {
                env: BTreeMap::from([("A; exit 99".into(), "value".into())]),
                ..Default::default()
            },
        }))
        .is_err()
    );
    Ok(())
}

#[test]
fn empty_paths_resolve_to_workspace() -> Result<()> {
    assert_eq!(guest_path(Path::new(""))?, "'/workspace/'");
    let command = prepare(ToolCall::Bash(Bash {
        command: "pwd".into(),
        options: BashOptions {
            cwd: Some("".into()),
            ..Default::default()
        },
    }))?;
    assert!(command.command.starts_with("cd '/workspace/' && "));
    Ok(())
}
