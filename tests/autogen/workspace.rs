#[path = "support/invocations.rs"]
mod invocations;

use std::{path::PathBuf, time::Duration};

use anyhow::Result;
use haas::{
    tools::{
        FileOffset, ReadFile, ReadFileOptions, Shell, ShellOptions, WorkspaceOperation, WriteFile,
        WriteFileOptions,
    },
    workspace::{
        LocalWorkspaceManager, WorkspaceConfig, WorkspaceData, WorkspaceManager,
        qemu::{Accelerator, ImageMetadata, Qemu, SshConfig},
    },
};

fn shell(command: &str) -> WorkspaceOperation {
    WorkspaceOperation::Shell(Shell {
        command: command.into(),
        options: Default::default(),
    })
}

#[tokio::test]
async fn image_metadata_comes_from_the_sidecar() -> Result<()> {
    let root = tempfile::tempdir()?;
    let disk = root.path().join("base.qcow2");
    assert!(ImageMetadata::read(&disk).await.is_err());

    std::fs::write(
        root.path().join("metadata.json"),
        r#"{"platform":"guest-platform"}"#,
    )?;
    assert_eq!(ImageMetadata::read(&disk).await?.platform, "guest-platform");

    std::fs::write(root.path().join("metadata.json"), r#"{"platform":""}"#)?;
    assert!(ImageMetadata::read(&disk).await.is_err());
    Ok(())
}

#[tokio::test]
async fn unknown_workspaces_and_failed_setup() -> Result<()> {
    let root = tempfile::tempdir()?;
    let database = haas::database::Database::new(std::sync::Arc::new(
        haas::database::SqliteStore::open(":memory:").await?,
    ));
    let manager = LocalWorkspaceManager::<Qemu>::new(
        database.clone(),
        root.path(),
        WorkspaceConfig::default(),
    )?;
    manager.close_workspace("missing").await?;
    assert!(
        manager
            .execute(
                "missing",
                haas::workspace::WorkspaceRequest {
                    operation: shell("true"),
                    invocation_id: "missing".into()
                }
            )
            .await
            .is_err()
    );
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
    let database = haas::database::Database::new(std::sync::Arc::new(
        haas::database::SqliteStore::open(":memory:").await?,
    ));
    let manager = LocalWorkspaceManager::<Qemu>::new(
        database.clone(),
        root.path(),
        WorkspaceConfig {
            vm: Qemu::builder()
                .disk(image.join("base.qcow2"))
                .seed(image.join("seed.img"))
                .ssh(SshConfig {
                    identity_file: Some(image.join("id_ed25519")),
                    ..Default::default()
                })
                .accelerator(Accelerator::Tcg),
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
    let first_thread = invocations::thread(&database, &first.id).await?;
    let second_thread = invocations::thread(&database, &second.id).await?;
    for id in [&first.id, &second.id] {
        assert!(root.path().join(id).join("workspace.tar.gz").is_file());
        assert!(root.path().join(id).join("vm/disk.qcow2").is_file());
    }

    assert_eq!(
        manager
            .execute(
                &first.id,
                invocations::request(&first_thread, shell("pwd")).await?
            )
            .await?
            .output
            .trim(),
        "/workspace"
    );
    let failure = manager
        .execute(
            &first.id,
            invocations::request(&first_thread, shell("printf failure >&2; exit 7")).await?,
        )
        .await?;
    assert_eq!(failure.exit_code, Some(7));
    assert_eq!(failure.output, "failure");

    let metadata = manager.metadata(&first.id).await?;
    assert!(!metadata.is_git_repo);
    assert_eq!(metadata.platform, "linux");
    assert_eq!(metadata.worktree, "/workspace");
    assert!(
        manager
            .execute(
                &first.id,
                invocations::request(&first_thread, shell("git init -q .")).await?
            )
            .await?
            .exit_code
            == Some(0)
    );
    let metadata = manager.metadata(&first.id).await?;
    assert!(metadata.is_git_repo);
    assert_eq!(metadata.worktree, "/workspace");
    assert!(!manager.metadata(&second.id).await?.is_git_repo);
    assert!(
        manager
            .execute(
                &first.id,
                invocations::request(
                    &first_thread,
                    shell("rm -rf .git && git init -q nested-repo")
                )
                .await?
            )
            .await?
            .exit_code
            == Some(0)
    );
    assert!(!manager.metadata(&first.id).await?.is_git_repo);

    let path = PathBuf::from("nested ' $(false)/file.txt");
    let content = "hello\n".repeat(30_000) + "EOF\n$(false)\n'\0end";
    manager
        .execute(
            &first.id,
            invocations::request(
                &first_thread,
                WorkspaceOperation::WriteFile(WriteFile {
                    path: path.clone(),
                    content: content.clone(),
                    options: WriteFileOptions {
                        create_parents: true,
                        append: false,
                    },
                }),
            )
            .await?,
        )
        .await?;
    assert_eq!(
        manager
            .execute(
                &first.id,
                invocations::request(
                    &first_thread,
                    WorkspaceOperation::ReadFile(ReadFile {
                        path: path.clone(),
                        options: Default::default(),
                    })
                )
                .await?
            )
            .await?
            .output,
        content
    );

    let read = WorkspaceOperation::ReadFile(ReadFile {
        path: "hello.txt".into(),
        options: ReadFileOptions {
            offset: FileOffset::Start(1),
            limit: Some(1),
        },
    });
    assert_eq!(
        manager
            .execute(
                &first.id,
                invocations::request(&first_thread, read.clone()).await?
            )
            .await?
            .output,
        "second\n"
    );
    assert_eq!(
        manager
            .execute(
                &second.id,
                invocations::request(&second_thread, read).await?
            )
            .await?
            .output,
        "second\n"
    );
    assert!(
        manager
            .execute(
                &second.id,
                invocations::request(
                    &second_thread,
                    WorkspaceOperation::ReadFile(ReadFile {
                        path: path.clone(),
                        options: Default::default(),
                    })
                )
                .await?
            )
            .await
            .is_err()
    );

    manager
        .execute(
            &first.id,
            invocations::request(
                &first_thread,
                WorkspaceOperation::WriteFile(WriteFile {
                    path: path.clone(),
                    content: "replacement".into(),
                    options: Default::default(),
                }),
            )
            .await?,
        )
        .await?;
    manager
        .execute(
            &first.id,
            invocations::request(
                &first_thread,
                WorkspaceOperation::WriteFile(WriteFile {
                    path: path.clone(),
                    content: " appended".into(),
                    options: WriteFileOptions {
                        append: true,
                        create_parents: false,
                    },
                }),
            )
            .await?,
        )
        .await?;
    assert_eq!(
        manager
            .execute(
                &first.id,
                invocations::request(
                    &first_thread,
                    WorkspaceOperation::ReadFile(ReadFile {
                        path,
                        options: Default::default(),
                    })
                )
                .await?
            )
            .await?
            .output,
        "replacement appended"
    );

    let error = manager
        .execute(
            &first.id,
            invocations::request(
                &first_thread,
                WorkspaceOperation::Shell(Shell {
                    command: "sleep 2".into(),
                    options: ShellOptions {
                        timeout: Some(Duration::from_millis(100)),
                        ..Default::default()
                    },
                }),
            )
            .await?,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("timeout"));

    manager.close_workspace(&first.id).await?;
    assert!(manager.metadata(&first.id).await.is_err());
    manager.close_workspace(&first.id).await?;
    assert!(
        manager
            .execute(
                &first.id,
                invocations::request(&first_thread, shell("true")).await?
            )
            .await
            .is_err()
    );

    assert_eq!(
        manager
            .execute(
                &second.id,
                invocations::request(&second_thread, shell("printf alive")).await?
            )
            .await?
            .output,
        "alive"
    );
    manager.close_workspace(&second.id).await?;

    Ok(())
}

#[path = "scripted_vm.rs"]
mod scripted_vm;
