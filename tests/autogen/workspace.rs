use std::path::PathBuf;

use anyhow::Result;
use haas::{
    tools::{Bash, ToolCall},
    workspace::{
        LocalWorkspaceManager, WorkspaceConfig, WorkspaceData,
        manager::WorkspaceManager,
        qemu::{Qemu, SshConfig},
    },
};

fn bash(command: &str) -> ToolCall {
    ToolCall::Bash(Bash {
        command: command.into(),
        options: Default::default(),
    })
}

#[tokio::test]
async fn unknown_workspaces_and_failed_setup() -> Result<()> {
    let root = tempfile::tempdir()?;
    let manager = LocalWorkspaceManager::new(root.path(), WorkspaceConfig::default())?;
    manager.stop_workspace("missing").await?;
    assert!(manager.execute("missing", bash("true")).await.is_err());
    let directory = tempfile::tempdir()?;
    assert!(
        manager
            .create_workspace(WorkspaceData {
                archive: directory.path().join("missing.tar.gz")
            })
            .await
            .is_err()
    );

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU and a prepared Alpine image"]
async fn real_local_workspaces() -> Result<()> {
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let root = tempfile::tempdir()?;
    let manager = LocalWorkspaceManager::new(
        root.path(),
        WorkspaceConfig {
            qemu: Qemu::builder()
                .disk(image.join("base.qcow2"))
                .seed(image.join("seed.img"))
                .ssh(SshConfig {
                    identity_file: Some(image.join("id_ed25519")),
                    ..Default::default()
                })
                .accelerator("tcg"),
            ..Default::default()
        },
    )?;
    let source = tempfile::tempdir()?;
    std::fs::write(source.path().join("hello.txt"), "first\nsecond\n")?;
    let archives = tempfile::tempdir()?;
    let archive = archives.path().join("workspace.tar.gz");
    assert!(
        std::process::Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .arg("-C")
            .arg(source.path())
            .arg(".")
            .status()?
            .success()
    );
    let data = WorkspaceData { archive };
    let (first, second) = tokio::try_join!(
        manager.create_workspace(data.clone()),
        manager.create_workspace(data)
    )?;
    assert_ne!(first.id, second.id);
    for id in [&first.id, &second.id] {
        assert!(root.path().join(id).join("workspace.tar.gz").is_file());
        assert!(root.path().join(id).join("vm/disk.qcow2").is_file());
    }

    let error = manager.execute(&first.id, bash("true")).await.unwrap_err();
    assert!(error.to_string().contains("not implemented"));

    manager.stop_workspace(&first.id).await?;
    manager.stop_workspace(&first.id).await?;
    assert!(manager.execute(&first.id, bash("true")).await.is_err());

    let error = manager.execute(&second.id, bash("true")).await.unwrap_err();
    assert!(error.to_string().contains("not implemented"));
    manager.stop_workspace(&second.id).await?;

    Ok(())
}
