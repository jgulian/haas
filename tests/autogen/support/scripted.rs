use std::{path::Path, time::Duration};

use anyhow::Result;
use haas::workspace::{
    WorkspaceConfig,
    scripted::{Request, Response, Scenario, Sequence, Step},
};

pub(crate) fn exec(command: &str, input: &[u8], output: &str) -> Step {
    Step {
        request: Request::Exec {
            command: command.into(),
            stdin: input.to_vec(),
            timeout: None,
        },
        result: Response::Output {
            stdout: output.into(),
            stderr: String::new(),
            exit_code: 0,
        },
    }
}

pub(crate) fn workspace(
    archive: &Path,
    tools: Vec<Step>,
    metadata_reads: usize,
) -> Result<WorkspaceConfig<Scenario>> {
    let mut steps = vec![
        exec("command -v git", b"", "/usr/bin/git\n"),
        exec(
            "doas -n mkdir -p /workspace /workspace-input && doas -n chown \"$(id -u):$(id -g)\" /workspace /workspace-input",
            b"",
            "",
        ),
        Step {
            request: Request::Upload {
                destination: "/workspace-input/workspace.tar.gz".into(),
                content: std::fs::read(archive)?,
            },
            result: Response::Uploaded,
        },
        exec(
            "tar -xzf /workspace-input/workspace.tar.gz -C /workspace",
            b"",
            "",
        ),
    ];
    steps.extend(tools);
    let metadata = Step {
        request: Request::Exec {
            command: "LC_ALL=C git -C /workspace rev-parse --show-toplevel".into(),
            stdin: vec![],
            timeout: None,
        },
        result: Response::Output {
            stdout: String::new(),
            stderr: "fatal: not a git repository".into(),
            exit_code: 128,
        },
    };

    Ok(WorkspaceConfig {
        vm: Scenario {
            version: 1,
            platform: "linux".into(),
            files: Default::default(),
            sequences: vec![
                Sequence {
                    name: "workspace".into(),
                    steps,
                },
                Sequence {
                    name: "metadata".into(),
                    steps: vec![metadata; metadata_reads],
                },
            ],
        },
        ready_timeout: Duration::from_secs(5),
    })
}
