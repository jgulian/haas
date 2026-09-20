use std::{collections::BTreeMap, io::Write, process::Stdio};

use super::*;
use crate::tools::{
    Bash, FileOffset, ReadFile, WriteFile, bash::BashOptions, read_file::ReadFileOptions,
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
fn sub_agent_execution_is_not_implemented() {
    let result = prepare(ToolCall::SubAgent(crate::tools::SubAgent::Create {
        prompt: "Explore the workspace".into(),
        system_prompt: None,
        model: "large".into(),
        block_on_completion: true,
    }));

    assert_eq!(
        result.err().unwrap().to_string(),
        "Haas subagent execution is not implemented"
    );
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
            offset: FileOffset::Start(1),
            limit: Some(2),
        },
    }))?;
    assert!(result.status.success());
    assert_eq!(result.stdout, b"' $(exit 99)\nEOF\n");

    let result = run(ToolCall::ReadFile(ReadFile {
        path: path.clone(),
        options: ReadFileOptions {
            offset: FileOffset::Start(0),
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
fn read_offsets_select_forward_and_preserve_line_endings() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("file ' with spaces");
    let cases = [
        (FileOffset::Start(0), None, "one\r\ntwø\nthree\nfour"),
        (FileOffset::Start(1), Some(2), "twø\nthree\n"),
        (FileOffset::Start(20), None, ""),
        (FileOffset::End(-2), None, "three\nfour"),
        (FileOffset::End(-3), Some(2), "twø\nthree\n"),
        (FileOffset::End(-20), Some(1), "one\r\n"),
        (FileOffset::End(isize::MIN), Some(1), "one\r\n"),
        (FileOffset::End(-20), None, "one\r\ntwø\nthree\nfour"),
        (FileOffset::End(isize::MIN), None, "one\r\ntwø\nthree\nfour"),
        (FileOffset::End(-1), Some(10), "four"),
        (FileOffset::End(-2), Some(0), ""),
        (FileOffset::End(0), None, ""),
        (FileOffset::End(1), Some(2), ""),
        (FileOffset::End(isize::MAX), None, ""),
    ];

    std::fs::write(&path, "one\r\ntwø\nthree\nfour")?;
    for (offset, limit, expected) in cases {
        let result = run(ToolCall::ReadFile(ReadFile {
            path: path.clone(),
            options: ReadFileOptions { offset, limit },
        }))?;
        assert!(result.status.success(), "{offset:?}: {:?}", result.stderr);
        assert_eq!(result.stdout, expected.as_bytes(), "{offset:?}, {limit:?}");
    }

    for (content, expected) in [("", ""), ("one\ntwo\n", "two\n"), ("one\n\n", "\n")] {
        std::fs::write(&path, content)?;
        let result = run(ToolCall::ReadFile(ReadFile {
            path: path.clone(),
            options: ReadFileOptions {
                offset: FileOffset::End(-1),
                limit: None,
            },
        }))?;
        assert!(result.status.success());
        assert_eq!(result.stdout, expected.as_bytes());
    }

    Ok(())
}

#[test]
fn end_reads_still_report_missing_files() -> Result<()> {
    let root = tempfile::tempdir()?;
    for (offset, limit) in [
        (FileOffset::End(0), None),
        (FileOffset::End(-3), Some(0)),
        (FileOffset::End(-3), Some(1)),
    ] {
        let result = run(ToolCall::ReadFile(ReadFile {
            path: root.path().join("missing"),
            options: ReadFileOptions { offset, limit },
        }))?;
        assert!(!result.status.success());
    }
    Ok(())
}

#[test]
fn read_offset_json_is_tagged_and_defaults_to_start() -> Result<()> {
    let read: ReadFile = serde_json::from_value(serde_json::json!({"path": "file"}))?;
    assert_eq!(read.options.offset, FileOffset::Start(0));

    for (offset, json) in [
        (FileOffset::Start(12), serde_json::json!({"start": 12})),
        (FileOffset::End(-12), serde_json::json!({"end": -12})),
    ] {
        assert_eq!(serde_json::to_value(offset)?, json);
        assert_eq!(serde_json::from_value::<FileOffset>(json)?, offset);
    }
    assert!(serde_json::from_value::<FileOffset>(serde_json::json!({"start": -1})).is_err());
    Ok(())
}

#[tokio::test]
async fn end_read_preserves_scripted_output_and_failures() -> Result<()> {
    use crate::workspace::scripted::{Scenario, ScriptedVm};

    let scenario = serde_json::json!({
        "version": 1,
        "platform": "linux",
        "sequences": [{
            "name": "read",
            "steps": [
                {
                    "request": {"type": "exec", "command": "tail -n 3 < '/workspace/file'"},
                    "result": {"type": "output", "stdout": "two\r\nthree\nfour", "exit_code": 0}
                },
                {
                    "request": {"type": "exec", "command": "tail -n 3 < '/workspace/file'"},
                    "result": {"type": "output", "stdout": "partial\n", "stderr": "read failed", "exit_code": 1}
                }
            ]
        }]
    });
    let vm = ScriptedVm::new(Scenario::from_json(&scenario.to_string())?)?;
    let read = ToolCall::ReadFile(ReadFile {
        path: "file".into(),
        options: ReadFileOptions {
            offset: FileOffset::End(-3),
            limit: None,
        },
    });

    let output = execute(&vm, read.clone()).await?;
    assert_eq!(output.output, "two\r\nthree\nfour");
    assert_eq!(output.exit_code, Some(0));
    assert!(
        execute(&vm, read)
            .await
            .unwrap_err()
            .to_string()
            .contains("read failed")
    );
    vm.assert_finished().await?;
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
