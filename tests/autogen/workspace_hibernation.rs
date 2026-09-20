use super::*;
use crate::{
    tools::Shell,
    workspace::scripted::{Request, Response, Scenario, ScriptedVm, Sequence, Step},
};

#[tokio::test]
async fn explicit_hibernation_preserves_commands_and_workspace_metadata() -> Result<()> {
    let root = tempfile::tempdir()?;
    let checkpoint = root.path().join("checkpoint");
    let workspace = Workspace {
        vm: ScriptedVm::new(Scenario {
            version: 1,
            platform: "scripted-linux".into(),
            files: Default::default(),
            sequences: vec![Sequence {
                name: "commands".into(),
                steps: ["before", "after"]
                    .into_iter()
                    .map(|text| Step {
                        request: Request::Exec {
                            command: format!("cd '/workspace' && sh -c '{text}'"),
                            stdin: vec![],
                            timeout: None,
                        },
                        result: Response::Output {
                            stdout: text.into(),
                            stderr: String::new(),
                            exit_code: 0,
                        },
                    })
                    .collect(),
            }],
        })?,
        image: ImageMetadata {
            platform: "scripted-linux".into(),
        },
    };
    let tool = |command: &str| {
        WorkspaceOperation::Shell(Shell {
            command: command.into(),
            options: Default::default(),
        })
    };
    assert_eq!(workspace.execute(tool("before")).await?.output, "before");
    let image = workspace.hibernate(&checkpoint).await?;
    let restored = Workspace::<ScriptedVm>::restore(
        &checkpoint,
        &root.path().join("restored"),
        image,
        Duration::from_secs(1),
    )
    .await?;
    assert_eq!(restored.image.platform, "scripted-linux");
    assert_eq!(restored.execute(tool("after")).await?.output, "after");
    restored.vm.assert_finished().await?;
    restored.teardown().await?;
    assert!(checkpoint.join("scripted.json").is_file());

    Ok(())
}
