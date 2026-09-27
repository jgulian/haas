#[path = "support/invocations.rs"]
mod invocations;

#[path = "support/inspect.rs"]
mod inspect;

use std::{
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::PathBuf,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use haas::{
    tools::{
        FileOffset, ReadFile, ReadFileOptions, Shell, ShellOptions, WorkspaceOperation, WriteFile,
        WriteFileOptions,
    },
    vm::{
        CheckpointSlot, ImageMetadata, VmDirectory,
        qemu::{Accelerator, Qemu, SshConfig},
    },
    workspace::{LocalWorkspaceManager, WorkspaceData, WorkspaceHint, WorkspaceManager},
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
#[ignore = "requires QEMU and a prepared Alpine image"]
async fn real_local_workspaces() -> Result<()> {
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let root = tempfile::tempdir()?;
    let database = haas::database::Database::new(
        haas::database::SqliteStore::open(root.path().join("haas.sqlite")).await?,
    );
    let manager = LocalWorkspaceManager::<Qemu>::new(
        database.clone(),
        root.path(),
        Qemu::builder(image.join("base.qcow2"))
            .seed(image.join("seed.img"))
            .ssh(SshConfig {
                identity_file: Some(image.join("id_ed25519")),
                ..Default::default()
            })
            .accelerator(accelerator()),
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
        assert!(root.path().join(id).join("disks/os-1.qcow2").is_file());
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

fn read_file(path: &str, offset: FileOffset, limit: Option<usize>) -> WorkspaceOperation {
    WorkspaceOperation::ReadFile(ReadFile {
        path: path.into(),
        options: ReadFileOptions { offset, limit },
    })
}

fn write_file(path: &str, content: &str, append: bool, create_parents: bool) -> WorkspaceOperation {
    WorkspaceOperation::WriteFile(WriteFile {
        path: path.into(),
        content: content.into(),
        options: WriteFileOptions {
            append,
            create_parents,
        },
    })
}

/// Requires qemu-img and debugfs (e2fsprogs) on the host.
#[tokio::test]
#[ignore = "requires QEMU, HAAS_QEMU_IMAGE with qemu-guest-agent, and e2fsprogs"]
async fn real_hibernated_file_tools_run_offline_and_replay_on_wake() -> Result<()> {
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let root = tempfile::tempdir()?;
    let database = haas::database::Database::new(
        haas::database::SqliteStore::open(root.path().join("haas.sqlite")).await?,
    );
    let manager = LocalWorkspaceManager::<Qemu>::new(
        database.clone(),
        root.path().join("work"),
        Qemu::builder(image.join("base.qcow2"))
            .seed(image.join("seed.img"))
            .ssh(SshConfig {
                identity_file: Some(image.join("id_ed25519")),
                ..Default::default()
            })
            .accelerator(accelerator()),
    )?;
    let source = tempfile::tempdir()?;
    std::fs::write(source.path().join("hello.txt"), "first\nsecond\n")?;
    std::fs::create_dir(source.path().join("bin"))?;
    std::fs::write(source.path().join("bin/run.sh"), "#!/bin/sh\necho ran\n")?;
    std::fs::set_permissions(
        source.path().join("bin/run.sh"),
        std::fs::Permissions::from_mode(0o755),
    )?;
    let archive = root.path().join("workspace.tar.gz");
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
    let id = manager
        .create_workspace(WorkspaceData { archive })
        .await?
        .id;
    let thread = invocations::thread(&database, &id).await?;
    let execute = async |operation| {
        manager
            .execute(&id, invocations::request(&thread, operation).await?)
            .await
    };

    // The archive arrives on the workspace disk, owned by the SSH user.
    let owners = execute(shell(
        "grep ' /workspace ' /proc/mounts | cut -d' ' -f3 && id -u && id -g && \
         stat -c '%n %u:%g %a' . hello.txt bin bin/run.sh && bin/run.sh && touch created",
    ))
    .await?;
    assert_eq!(owners.exit_code, Some(0), "{}", owners.output);
    assert_eq!(
        owners.output,
        "ext4\n1001\n1001\n. 1001:1001 755\nhello.txt 1001:1001 644\n\
         bin 1001:1001 755\nbin/run.sh 1001:1001 755\nran\n"
    );

    let notes = "dir with space/it's \"quoted\".txt";
    execute(write_file(notes, "a\nb\r\nc\n\nd", false, true)).await?;
    let reads: Vec<WorkspaceOperation> = [
        (FileOffset::Start(0), None),
        (FileOffset::Start(1), Some(2)),
        (FileOffset::Start(3), None),
        (FileOffset::Start(9), None),
        (FileOffset::End(-2), None),
        (FileOffset::End(-4), Some(2)),
        (FileOffset::End(0), None),
    ]
    .into_iter()
    .map(|(offset, limit)| read_file(notes, offset, limit))
    .chain([read_file(
        "../workspace/hello.txt",
        FileOffset::Start(1),
        None,
    )])
    .collect();
    let mut online = Vec::new();
    for read in &reads {
        online.push(execute(read.clone()).await?.output);
    }

    manager.hint(&id, WorkspaceHint::TurnStarted).await?;
    manager.hint(&id, WorkspaceHint::TurnStarted).await?;
    manager.hint(&id, WorkspaceHint::TurnFinished).await?;
    let directory = VmDirectory::new(root.path().join("work").join(&id));
    assert_eq!(
        chains(&directory, CheckpointSlot::One)?,
        [
            vec!["os-1.qcow2".to_owned()],
            vec!["workspace-1.raw".to_owned()]
        ]
    );
    assert!(directory.runtime().path().is_dir());
    execute(write_file("after-persist.txt", "persisted\n", false, false)).await?;

    manager.hint(&id, WorkspaceHint::TurnFinished).await?;
    let slot = directory.slot(CheckpointSlot::Two);
    assert!(slot.manifest().is_file());
    assert!(!directory.runtime().path().exists());
    let [os, workspace] = chains(&directory, CheckpointSlot::Two)?;
    assert_eq!((os.len(), workspace.len()), (1, 1));
    assert!(workspace[0].ends_with(".raw"));
    let mut referenced: Vec<String> = chains(&directory, CheckpointSlot::One)?
        .into_iter()
        .chain([os, workspace])
        .flatten()
        .collect();
    referenced.sort();
    referenced.dedup();
    let mut files: Vec<String> = std::fs::read_dir(directory.path().join("disks"))?
        .map(|entry| Ok(entry?.file_name().into_string().unwrap()))
        .collect::<Result<_>>()?;
    files.sort();
    assert_eq!(files, referenced);
    let checkpoint = database
        .workspace(&id)
        .await?
        .context("Workspace missing")?
        .checkpoint()
        .await?
        .context("Checkpoint missing")?;
    assert_eq!(
        checkpoint.through,
        inspect::tool_calls(root.path().join("haas.sqlite"), &id)?.len() as u64
    );

    let started = Instant::now();
    let first = execute(reads[0].clone()).await?.output;
    let first_read = started.elapsed();
    let started = Instant::now();
    let cached = execute(reads[0].clone()).await?.output;
    let cached_read = started.elapsed();
    assert_eq!(first, online[0]);
    assert_eq!(cached, online[0]);
    for (read, online) in reads.iter().zip(&online) {
        assert_eq!(&execute(read.clone()).await?.output, online, "{read:?}");
    }
    let missing = execute(read_file("absent.txt", FileOffset::Start(0), None)).await;
    assert!(format!("{:#}", missing.unwrap_err()).contains("No such file or directory"));
    let directory_read = execute(read_file("dir with space", FileOffset::Start(0), None)).await;
    assert!(format!("{:#}", directory_read.unwrap_err()).contains("Is a directory"));

    execute(write_file("offline/new.txt", "offline\n", false, true)).await?;
    execute(write_file(notes, "\ne", true, false)).await?;
    assert_eq!(
        execute(read_file("offline/new.txt", FileOffset::Start(0), None))
            .await?
            .output,
        "offline\n"
    );
    assert_eq!(
        execute(read_file(notes, FileOffset::End(-2), None))
            .await?
            .output,
        "d\ne"
    );
    assert!(!directory.runtime().path().exists());

    // Only the workspace disk is readable offline; any other path wakes the VM.
    let started = Instant::now();
    let hostname = execute(read_file("/etc/hostname", FileOffset::Start(0), None)).await?;
    let wake = started.elapsed();
    assert_eq!(hostname.output, "haas-vm\n");
    assert!(slot.manifest().is_file());
    assert!(directory.runtime().path().is_dir());
    let woken = execute(shell(
        "cat offline/new.txt && cat \"dir with space/it's \\\"quoted\\\".txt\" && cat after-persist.txt",
    ))
    .await?;
    assert_eq!(woken.output, "offline\na\nb\r\nc\n\nd\nepersisted\n");
    eprintln!(
        "offline first read {first_read:?}, cached read {cached_read:?}, wake with replay {wake:?}"
    );
    manager.close_workspace(&id).await?;

    Ok(())
}

/// Prints median lifecycle timings over HAAS_BENCH_RUNS (default 5) workspaces from HAAS_BENCH_ARCHIVE
/// with HAAS_BENCH_PERSISTS (default 3) persists each; HAAS_BENCH_OFFLINE=0 restores for reads.
#[tokio::test]
#[ignore = "benchmark; requires QEMU, HAAS_QEMU_IMAGE and HAAS_BENCH_ARCHIVE"]
async fn benchmark_workspace_lifecycle() -> Result<()> {
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let archive = PathBuf::from(std::env::var("HAAS_BENCH_ARCHIVE")?);
    let runs: usize = std::env::var("HAAS_BENCH_RUNS").map_or(Ok(5), |runs| runs.parse())?;
    let persists: usize =
        std::env::var("HAAS_BENCH_PERSISTS").map_or(Ok(3), |persists| persists.parse())?;
    let offline = std::env::var("HAAS_BENCH_OFFLINE").as_deref() != Ok("0");
    let root = tempfile::tempdir()?;
    let database = haas::database::Database::new(
        haas::database::SqliteStore::open(root.path().join("haas.sqlite")).await?,
    );
    let manager = LocalWorkspaceManager::<Qemu>::new(
        database.clone(),
        root.path().join("work"),
        Qemu::builder(image.join("base.qcow2"))
            .seed(image.join("seed.img"))
            .ssh(SshConfig {
                identity_file: Some(image.join("id_ed25519")),
                ..Default::default()
            })
            .accelerator(accelerator()),
    )?;
    let read = |path: &str| {
        WorkspaceOperation::ReadFile(ReadFile {
            path: path.into(),
            options: Default::default(),
        })
    };
    let mut metrics: Vec<(&str, Vec<f64>)> = Vec::new();
    let mut record = |name, value: f64| match metrics.iter_mut().find(|(n, _)| *n == name) {
        Some((_, values)) => values.push(value),
        None => metrics.push((name, vec![value])),
    };
    let size = |path: PathBuf| -> Result<(f64, f64)> {
        let metadata = std::fs::metadata(path)?;
        Ok((
            metadata.len() as f64 / 1048576.0,
            (metadata.blocks() * 512) as f64 / 1048576.0,
        ))
    };

    for _ in 0..runs {
        let started = Instant::now();
        let id = manager
            .create_workspace(WorkspaceData {
                archive: archive.clone(),
            })
            .await?
            .id;
        record("create (s)", started.elapsed().as_secs_f64());
        let thread = invocations::thread(&database, &id).await?;
        let execute = async |operation| -> Result<(f64, String)> {
            let started = Instant::now();
            let output = manager
                .execute(&id, invocations::request(&thread, operation).await?)
                .await?;
            Ok((started.elapsed().as_secs_f64() * 1000.0, output.output))
        };

        let (shell_ms, listing) = execute(shell("ls | wc -l")).await?;
        assert!(listing.trim().parse::<u32>()? > 0);
        record("shell exec (ms)", shell_ms);
        let (read_ms, readme) = execute(read("README.md")).await?;
        record("online ReadFile (ms)", read_ms);

        let directory = VmDirectory::new(root.path().join("work").join(&id));
        let current = async || -> Result<CheckpointSlot> {
            Ok(database
                .workspace(&id)
                .await?
                .context("Workspace missing")?
                .checkpoint()
                .await?
                .context("Checkpoint missing")?
                .slot)
        };
        manager.hint(&id, WorkspaceHint::TurnStarted).await?;
        for _ in 0..persists {
            manager.hint(&id, WorkspaceHint::TurnStarted).await?;
            let (_, output) = execute(shell(
                "dd if=/dev/urandom of=churn bs=1M count=8 status=none && echo ok",
            ))
            .await?;
            assert_eq!(output.trim(), "ok");
            let started = Instant::now();
            manager.hint(&id, WorkspaceHint::TurnFinished).await?;
            record("persist via hint (s)", started.elapsed().as_secs_f64());
        }
        if persists > 0 {
            let [os, _] = chains(&directory, current().await?)?;
            record("OS chain length after persists", os.len() as f64);
            let (_, allocated) = directory_size(directory.path().join("disks"))?;
            record("disks/ allocated after persists (MiB)", allocated);
        }

        let started = Instant::now();
        manager.hint(&id, WorkspaceHint::TurnFinished).await?;
        record("hibernate (s)", started.elapsed().as_secs_f64());
        let [os, workspace] = chains(&directory, current().await?)?;
        record("OS chain length after hibernate", os.len() as f64);
        let (logical, allocated) = size(directory.path().join("disks").join(&os[0]))?;
        record("OS disk qcow2 logical (MiB)", logical);
        record("OS disk qcow2 allocated (MiB)", allocated);
        let (logical, allocated) = size(directory.path().join("disks").join(&workspace[0]))?;
        record("workspace raw logical (MiB)", logical);
        record("workspace raw allocated (MiB)", allocated);
        let (_, allocated) = directory_size(directory.path().join("disks"))?;
        record("disks/ allocated after hibernate (MiB)", allocated);
        let mut slots = 0.0;
        for slot in [CheckpointSlot::One, CheckpointSlot::Two] {
            if directory.slot(slot).path().exists() {
                slots += directory_size(directory.slot(slot).path().to_path_buf())?.1;
            }
        }
        record("slots allocated after hibernate (MiB)", slots);

        if offline {
            let (first_ms, first) = execute(read("README.md")).await?;
            assert_eq!(first, readme);
            record("offline first ReadFile (ms)", first_ms);
            let (cached_ms, _) = execute(read("README.md")).await?;
            record("offline cached ReadFile (ms)", cached_ms);
            let (uncached_ms, _) = execute(read("Cargo.toml")).await?;
            record("offline uncached ReadFile (ms)", uncached_ms);
        }
        let (wake_ms, _) = execute(shell("true")).await?;
        record("wake: Shell after hibernate (s)", wake_ms / 1000.0);
        manager.close_workspace(&id).await?;
    }

    println!("| metric | median | min | max |\n|---|---|---|---|");
    for (name, mut values) in metrics {
        values.sort_by(f64::total_cmp);
        println!(
            "| {name} | {:.3} | {:.3} | {:.3} |",
            values[values.len() / 2],
            values[0],
            values[values.len() - 1]
        );
    }

    Ok(())
}

fn accelerator() -> Accelerator {
    match std::env::var("HAAS_QEMU_ACCELERATOR").as_deref() {
        Ok("kvm") => Accelerator::Kvm,
        _ => Accelerator::Tcg,
    }
}

/// The OS and workspace disk chains a slot's manifest names, base first.
fn chains(directory: &VmDirectory, slot: CheckpointSlot) -> Result<[Vec<String>; 2]> {
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.slot(slot).manifest())?)?;

    Ok(["os", "workspace"].map(|disk| {
        manifest["disks"][disk]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect()
    }))
}

/// Logical and allocated MiB of every file in `path`.
fn directory_size(path: PathBuf) -> Result<(f64, f64)> {
    let mut total = (0.0, 0.0);
    for entry in std::fs::read_dir(path)? {
        let metadata = entry?.metadata()?;
        total.0 += metadata.len() as f64 / 1048576.0;
        total.1 += (metadata.blocks() * 512) as f64 / 1048576.0;
    }

    Ok(total)
}

#[path = "workspace_manager.rs"]
mod workspace_manager;
