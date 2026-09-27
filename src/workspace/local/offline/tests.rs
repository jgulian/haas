use std::{io::ErrorKind, os::unix::fs::PermissionsExt, process::Stdio, time::Duration};

use anyhow::ensure;
use async_trait::async_trait;
use tokio::io::AsyncWriteExt;

use super::*;
use crate::network::NetworkAttachment;
use crate::tools::{FileOffset, ReadFileOptions, WorkspaceOperation, WriteFileOptions};
use crate::vm::{CheckpointSlot, CommandOutput, ImageMetadata, VmDirectory};
use crate::workspace::local::execution;

/// Runs online operations in the host shell, where tests address files by absolute host
/// paths. `tools` shadows the host's file tools with BusyBox applets, matching the Alpine
/// guest. Its offline disk serves the checkpoint slot directory as the workspace filesystem.
struct HostVm {
    tools: PathBuf,
}

struct HostDisk {
    root: PathBuf,
}

#[async_trait]
impl OfflineDisk for HostDisk {
    async fn read_file(&self, path: &Path) -> Result<OfflineFile> {
        let path = self.root.join(path.strip_prefix("/")?);
        match tokio::fs::metadata(&path).await {
            Ok(metadata) if metadata.is_dir() => Ok(OfflineFile::Directory),
            Ok(_) => Ok(OfflineFile::Regular(tokio::fs::read(&path).await?)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(OfflineFile::Missing),
            Err(error) => Err(error.into()),
        }
    }
}

#[async_trait]
impl Vm for HostVm {
    type Config = ();
    type OfflineDisk = HostDisk;

    async fn persist(&self, _slot: CheckpointSlot, _generation: u64) -> Result<()> {
        bail!("unused")
    }

    async fn hibernate(&self, _slot: CheckpointSlot, _generation: u64) -> Result<()> {
        bail!("unused")
    }

    async fn restore(
        _directory: &VmDirectory,
        _slot: CheckpointSlot,
        _attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        bail!("unused")
    }

    async fn verify_slot_files(_slot: &SlotFiles) -> Result<()> {
        Ok(())
    }

    async fn remove_unreferenced_files(_directory: &VmDirectory) -> Result<()> {
        Ok(())
    }

    async fn open_offline_disk(slot: &SlotFiles) -> Result<Self::OfflineDisk> {
        Ok(HostDisk {
            root: slot.path().to_path_buf(),
        })
    }

    async fn spawn(
        _config: (),
        _archive: &Path,
        _directory: &VmDirectory,
    ) -> Result<(Self, ImageMetadata)> {
        bail!("unused")
    }

    async fn wait_until_ready(&self) -> Result<()> {
        Ok(())
    }

    async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        _timeout: Option<Duration>,
    ) -> Result<CommandOutput> {
        let path = format!(
            "{}:{}",
            self.tools.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut child = tokio::process::Command::new("sh")
            .args(["-c", command])
            .env("PATH", path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        child.stdin.take().unwrap().write_all(input).await?;
        let output = child.wait_with_output().await?;

        Ok(CommandOutput {
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            exit_code: output.status.code().unwrap_or(-1),
        })
    }

    async fn kill(self) -> Result<()> {
        Ok(())
    }
}

fn read(path: &Path, offset: FileOffset, limit: Option<usize>) -> ReadFile {
    ReadFile {
        path: path.to_path_buf(),
        options: ReadFileOptions { offset, limit },
    }
}

fn write(path: &str, content: &str, append: bool, create_parents: bool) -> WriteFile {
    WriteFile {
        path: path.into(),
        content: content.into(),
        options: WriteFileOptions {
            append,
            create_parents,
        },
    }
}

fn pending(writes: impl IntoIterator<Item = WriteFile>) -> VecDeque<OfflineCall> {
    writes
        .into_iter()
        .enumerate()
        .map(|(record, write)| OfflineCall {
            record: record as u64,
            operation: OfflineOperation::write(write),
        })
        .collect()
}

#[test]
fn guest_paths_resolve_under_workspace_lexically() {
    let cases = [
        ("file", "/workspace/file"),
        ("./a/./b/", "/workspace/a/b"),
        ("a/../b", "/workspace/b"),
        ("../etc/passwd", "/etc/passwd"),
        ("../../../..", "/"),
        ("/tmp/x", "/tmp/x"),
        ("/tmp/../x", "/x"),
    ];
    for (path, expected) in cases {
        assert_eq!(guest_path(Path::new(path)), Path::new(expected), "{path}");
    }
}

#[test]
fn only_workspace_paths_are_served_offline() {
    for path in ["file", "", "a/../b", "/workspace/x", "../workspace/x"] {
        assert!(in_workspace(Path::new(path)), "{path}");
    }
    for path in ["/etc/passwd", "..", "../workspaces/x", "/tmp/x"] {
        assert!(!in_workspace(Path::new(path)), "{path}");
    }
}

#[test]
fn buffered_writes_apply_in_order() {
    let file = Path::new("/workspace/file");
    let writes = pending([
        write("file", "first\n", false, false),
        write("other", "ignored", false, false),
        write("file", "second\n", true, false),
        write("./file", "third", true, false),
    ]);
    assert_eq!(
        apply(OfflineFile::Regular(b"base\n".to_vec()), file, &writes),
        OfflineFile::Regular(b"first\nsecond\nthird".to_vec())
    );

    let appends = pending([write("file", "tail", true, false)]);
    assert_eq!(
        apply(OfflineFile::Regular(b"base\n".to_vec()), file, &appends),
        OfflineFile::Regular(b"base\ntail".to_vec())
    );
    assert_eq!(
        apply(OfflineFile::Missing, file, &appends),
        OfflineFile::Regular(b"tail".to_vec())
    );
    assert_eq!(
        apply(OfflineFile::Missing, file, &pending([])),
        OfflineFile::Missing
    );
}

#[test]
fn create_parents_turns_missing_ancestors_into_directories() {
    let writes = pending([
        write("a/b/c", "nested", false, true),
        write("x/y", "no parents", false, false),
    ]);
    for ancestor in ["/workspace/a", "/workspace/a/b"] {
        assert_eq!(
            apply(OfflineFile::Missing, Path::new(ancestor), &writes),
            OfflineFile::Directory
        );
    }
    assert_eq!(
        apply(OfflineFile::Missing, Path::new("/workspace/x"), &writes),
        OfflineFile::Missing
    );
    assert_eq!(
        apply(OfflineFile::Missing, Path::new("/workspace/ab"), &writes),
        OfflineFile::Missing
    );
    assert_eq!(
        apply(OfflineFile::Missing, Path::new("/workspace/a/b/c"), &writes),
        OfflineFile::Regular(b"nested".to_vec())
    );
}

/// Requires BusyBox on the host, since the guest's file tools are BusyBox applets.
#[tokio::test]
async fn selection_matches_online_reads() -> Result<()> {
    let root = tempfile::tempdir()?;
    let busybox = std::process::Command::new("busybox")
        .arg("true")
        .status()
        .context("selection parity requires busybox on PATH")?;
    ensure!(busybox.success(), "busybox true failed");
    let tools = root.path().join("tools");
    std::fs::create_dir(&tools)?;
    for applet in ["cat", "head", "sed", "tail"] {
        let wrapper = tools.join(applet);
        std::fs::write(
            &wrapper,
            format!("#!/bin/sh\nexec busybox {applet} \"$@\"\n"),
        )?;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))?;
    }
    let vm = HostVm { tools };
    let path = root.path().join("file");
    let contents = [
        "",
        "\n",
        "one",
        "one\n",
        "one\ntwo",
        "one\ntwo\n",
        "\n\nthree\r\n\nfive",
        "one\ntwo\nthree\nfour\nfive\nsix\n",
    ];
    let mut offsets: Vec<FileOffset> = (0..8).map(FileOffset::Start).collect();
    offsets.extend((-8..=1).map(FileOffset::End));
    let limits = [None, Some(0), Some(1), Some(2), Some(3), Some(10)];

    for content in contents {
        std::fs::write(&path, content)?;
        for offset in &offsets {
            for limit in limits {
                let request = read(&path, *offset, limit);
                let online =
                    execution::execute(&vm, WorkspaceOperation::ReadFile(request.clone())).await?;
                let offline =
                    String::from_utf8_lossy(&request.select(content.as_bytes())?).into_owned();
                assert_eq!(offline, online.output, "{content:?} {offset:?} {limit:?}");
            }
        }
    }

    Ok(())
}

#[test]
fn selection_rejects_ranges_the_online_read_rejects() {
    let too_large = |offset, limit| {
        ReadFile {
            path: "file".into(),
            options: ReadFileOptions {
                offset: FileOffset::Start(offset),
                limit,
            },
        }
        .select(b"line\n")
        .unwrap_err()
        .to_string()
    };
    assert_eq!(too_large(usize::MAX, None), "Read offset is too large");
    assert_eq!(too_large(1, Some(usize::MAX)), "Read range is too large");
}

#[tokio::test]
async fn offline_writes_validate_against_checkpoint_and_buffer() -> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = VmDirectory::new(root.path());
    let slot = directory.slot(CheckpointSlot::One);
    let base = slot.path();
    std::fs::create_dir(base)?;
    std::fs::write(
        slot.manifest(),
        r#"{"kind":"hibernate","generation":1,"disks":{"os":[],"workspace":[]}}"#,
    )?;
    std::fs::write(slot.memory(), "")?;
    std::fs::create_dir(base.join("dir"))?;
    std::fs::write(base.join("file"), "base\n")?;
    let mut checkpoint = OfflineCheckpoint::<HostVm>::new(directory.slot(CheckpointSlot::One), 1);
    let mut writes = VecDeque::new();

    let mut rejected = async |write: WriteFile| {
        checkpoint
            .write(write, 0, &VecDeque::new())
            .await
            .err()
            .unwrap()
            .to_string()
    };
    assert!(
        rejected(write("dir", "", false, false))
            .await
            .ends_with("Is a directory")
    );
    assert!(
        rejected(write("missing/file", "", false, false))
            .await
            .ends_with("No such file or directory")
    );
    assert!(
        rejected(write("file/child", "", false, true))
            .await
            .contains("Not a directory")
    );

    for (record, write) in [
        write("file", "more\n", true, false),
        write("new/deep/file", "deep", false, true),
        write("new/sibling", "sibling", false, false),
    ]
    .into_iter()
    .enumerate()
    {
        let pending = checkpoint.write(write, record as u64 + 1, &writes).await?;
        writes.push_back(pending);
    }
    assert_eq!(
        writes.iter().map(|write| write.record).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert!(!base.join("new").exists(), "offline writes only validate");
    let error = checkpoint
        .write(write("new/sibling/child", "", false, true), 4, &writes)
        .await
        .err()
        .unwrap();
    assert!(error.to_string().ends_with("sibling: Not a directory"));
    assert_eq!(writes.len(), 3);

    let contents = async |checkpoint: &mut OfflineCheckpoint<HostVm>, name: &str| {
        checkpoint
            .read(&read(Path::new(name), FileOffset::Start(0), None), &writes)
            .await
            .map(|output| output.output)
    };
    assert_eq!(contents(&mut checkpoint, "file").await?, "base\nmore\n");
    assert_eq!(contents(&mut checkpoint, "new/deep/file").await?, "deep");
    assert_eq!(contents(&mut checkpoint, "new/sibling").await?, "sibling");
    assert!(
        contents(&mut checkpoint, "new")
            .await
            .unwrap_err()
            .to_string()
            .ends_with("Is a directory")
    );

    // Checkpoint contents are cached; later disk changes are not observed.
    std::fs::write(base.join("file"), "changed\n")?;
    assert_eq!(contents(&mut checkpoint, "file").await?, "base\nmore\n");

    Ok(())
}
