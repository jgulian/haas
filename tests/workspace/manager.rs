use super::{inspect, invocations};

use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use haas::{
    database::{
        Database, SqliteStore, WorkspaceCheckpoint, WorkspaceRecord, WorkspaceState,
        WorkspaceToolCall,
    },
    network::NetworkAttachment,
    tools::{
        FileOffset, ReadFile, ReadFileOptions, Shell, WorkspaceOperation, WriteFile,
        WriteFileOptions, analyze,
    },
    vm::{
        CheckpointKind, CheckpointSlot, CommandOutput, ImageMetadata, OfflineDisk, OfflineFile,
        SlotFiles, Vm, VmDirectory,
    },
    workspace::{
        LocalWorkspaceManager, RefCountedTurnPolicy, ResidencyAction, WorkspaceData, WorkspaceHint,
        WorkspaceManager, WorkspaceResidency, WorkspaceResidencyPolicy, WorkspaceResidencySource,
    },
};
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::Notify;

tokio::task_local! {
    /// `Vm::restore` receives only paths, so each test scopes its controls to its own task.
    static CONTROLS: Arc<TrackingControls>;
}

struct Setup<P: WorkspaceResidencyPolicy = RefCountedTurnPolicy> {
    root: TempDir,
    archive: PathBuf,
    database: Database,
    manager: LocalWorkspaceManager<TrackingVm, P>,
}

async fn setup<P: WorkspaceResidencyPolicy + Default>() -> Result<Setup<P>> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("input.tar.gz");
    std::fs::write(&archive, b"archive fixture")?;
    let database = Database::new(SqliteStore::open(root.path().join("db.sqlite")).await?);
    let manager = LocalWorkspaceManager::new(database.clone(), root.path().join("work"), ())?;

    Ok(Setup {
        root,
        archive,
        database,
        manager,
    })
}

async fn tracked<F>(test: impl FnOnce(Arc<TrackingControls>) -> F) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let controls = Arc::new(TrackingControls::default());
    CONTROLS.scope(controls.clone(), test(controls)).await
}

async fn state(database: &Database, id: &str) -> Result<WorkspaceState> {
    Ok(database
        .workspace(id)
        .await?
        .context("Workspace missing")?
        .record()
        .state
        .clone())
}

async fn checkpoint(database: &Database, id: &str) -> Result<Option<WorkspaceCheckpoint>> {
    database
        .workspace(id)
        .await?
        .context("Workspace missing")?
        .checkpoint()
        .await
}

async fn through(database: &Database, id: &str) -> Result<Option<u64>> {
    Ok(checkpoint(database, id)
        .await?
        .map(|checkpoint| checkpoint.through))
}

fn slot(root: &TempDir, id: &str, slot: CheckpointSlot) -> PathBuf {
    VmDirectory::new(root.path().join("work").join(id))
        .slot(slot)
        .path()
        .to_path_buf()
}

fn tool_calls(database_path: &Path, id: &str) -> Result<Vec<WorkspaceToolCall>> {
    inspect::tool_calls(database_path, id)
}

fn shell(command: &str) -> WorkspaceOperation {
    WorkspaceOperation::Shell(Shell {
        command: command.into(),
        options: Default::default(),
    })
}

fn output(stdout: &str, stderr: &str, exit_code: i32) -> Result<CommandOutput, String> {
    Ok(CommandOutput {
        stdout: stdout.into(),
        stderr: stderr.into(),
        exit_code,
    })
}

#[derive(Default)]
struct EvictAnotherWorkspace;

impl WorkspaceResidencyPolicy for EvictAnotherWorkspace {
    fn on_hint<W: WorkspaceResidencySource>(
        &mut self,
        workspace_id: &str,
        hint: WorkspaceHint,
        workspaces: &HashMap<String, W>,
    ) -> Result<Vec<ResidencyAction>> {
        match hint {
            WorkspaceHint::TurnStarted => Ok(vec![ResidencyAction::Resume {
                workspace_id: workspace_id.into(),
            }]),
            WorkspaceHint::TurnFinished => {
                let mut target: Option<&String> = None;
                for (id, workspace) in workspaces {
                    if id != workspace_id
                        && workspace.residency() == WorkspaceResidency::Resident
                        && target.is_none_or(|current| id < current)
                    {
                        target = Some(id);
                    }
                }
                Ok(target
                    .map(|id| {
                        vec![ResidencyAction::Hibernate {
                            workspace_id: id.clone(),
                        }]
                    })
                    .unwrap_or_default())
            }
        }
    }

    fn forget(&mut self, _workspace_id: &str) {}
}

#[derive(Default)]
struct TrackingControls {
    spawned: AtomicUsize,
    killed: AtomicBool,
    fail_hibernate: AtomicBool,
    block_hibernate: AtomicBool,
    block_restore: AtomicBool,
    blocked: Notify,
    /// Answers the next commands of any VM in order; unqueued commands print the VM's label.
    responses: Mutex<VecDeque<Result<CommandOutput, String>>>,
    /// Every guest command with its input, in execution order.
    commands: Mutex<Vec<(String, String)>>,
    restored: AtomicUsize,
    /// Workspace filesystem paths served offline; unlisted paths are missing.
    disk: Mutex<HashMap<PathBuf, OfflineFile>>,
    disk_reads: AtomicUsize,
    /// Slot directories opened for offline reads, in order.
    opened: Mutex<Vec<PathBuf>>,
}

impl TrackingControls {
    /// Parks the caller forever once it reaches a blocked transition, so a test can cancel it there.
    async fn pause(&self, block: &AtomicBool) {
        if block.load(Ordering::SeqCst) {
            self.blocked.notify_one();
            std::future::pending::<()>().await;
        }
    }

    fn respond(&self, response: Result<CommandOutput, String>) {
        self.responses.lock().unwrap().push_back(response);
    }
}

struct TrackingDisk {
    controls: Arc<TrackingControls>,
}

#[async_trait]
impl OfflineDisk for TrackingDisk {
    async fn read_file(&self, path: &Path) -> Result<OfflineFile> {
        self.controls.disk_reads.fetch_add(1, Ordering::SeqCst);
        let disk = self.controls.disk.lock().unwrap();

        Ok(disk.get(path).cloned().unwrap_or(OfflineFile::Missing))
    }
}

struct TrackingVm {
    label: String,
    directory: VmDirectory,
    controls: Arc<TrackingControls>,
}

impl TrackingVm {
    async fn write_slot(
        &self,
        slot: CheckpointSlot,
        kind: CheckpointKind,
        generation: u64,
    ) -> Result<()> {
        let files = self.directory.slot(slot);
        tokio::fs::create_dir(files.path()).await?;
        tokio::fs::write(files.path().join("label"), &self.label).await?;
        tokio::fs::write(files.memory(), b"").await?;
        tokio::fs::write(files.manifest(), manifest(kind, generation)).await?;

        Ok(())
    }
}

fn manifest(kind: CheckpointKind, generation: u64) -> Vec<u8> {
    let kind = match kind {
        CheckpointKind::Persist => "persist",
        CheckpointKind::Hibernate => "hibernate",
    };

    serde_json::to_vec(&json!({
        "kind": kind,
        "generation": generation,
        "disks": { "os": [], "workspace": [] },
    }))
    .unwrap()
}

#[async_trait]
impl Vm for TrackingVm {
    type Config = ();
    type OfflineDisk = TrackingDisk;

    async fn persist(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        self.write_slot(slot, CheckpointKind::Persist, generation)
            .await
    }

    /// Writes a complete slot, then fails or parks as instructed, like a crash before the flip.
    async fn hibernate(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        self.write_slot(slot, CheckpointKind::Hibernate, generation)
            .await?;
        if self.controls.fail_hibernate.load(Ordering::SeqCst) {
            bail!("injected hibernation failure");
        }
        self.controls.pause(&self.controls.block_hibernate).await;

        Ok(())
    }

    async fn restore(
        directory: &VmDirectory,
        slot: CheckpointSlot,
        _attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        let label = tokio::fs::read_to_string(directory.slot(slot).path().join("label")).await?;
        let controls = CONTROLS.get();
        tokio::fs::create_dir(directory.runtime().path()).await?;
        controls.pause(&controls.block_restore).await;
        controls.restored.fetch_add(1, Ordering::SeqCst);

        Ok(Self {
            label,
            directory: directory.clone(),
            controls,
        })
    }

    async fn verify_slot_files(_slot: &SlotFiles) -> Result<()> {
        Ok(())
    }

    async fn remove_unreferenced_files(_directory: &VmDirectory) -> Result<()> {
        Ok(())
    }

    async fn open_offline_disk(slot: &SlotFiles) -> Result<Self::OfflineDisk> {
        tokio::fs::read_to_string(slot.path().join("label")).await?;
        let controls = CONTROLS.get();
        controls
            .opened
            .lock()
            .unwrap()
            .push(slot.path().to_path_buf());

        Ok(TrackingDisk { controls })
    }

    async fn spawn(
        _config: (),
        archive: &Path,
        directory: &VmDirectory,
    ) -> Result<(Self, ImageMetadata)> {
        tokio::fs::read(archive).await?;
        let controls = CONTROLS.get();
        let number = controls.spawned.fetch_add(1, Ordering::SeqCst) + 1;
        tokio::fs::create_dir(directory.runtime().path()).await?;

        Ok((
            Self {
                label: format!("vm-{number}"),
                directory: directory.clone(),
                controls,
            },
            ImageMetadata {
                platform: "tracking-linux".into(),
            },
        ))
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
        self.controls
            .commands
            .lock()
            .unwrap()
            .push((command.into(), String::from_utf8_lossy(input).into_owned()));
        let response = self.controls.responses.lock().unwrap().pop_front();
        match response {
            Some(Ok(output)) => Ok(output),
            Some(Err(message)) => bail!("{message}"),
            None => Ok(CommandOutput {
                stdout: self.label.clone(),
                stderr: String::new(),
                exit_code: 0,
            }),
        }
    }

    async fn kill(self) -> Result<()> {
        self.controls.killed.store(true, Ordering::SeqCst);

        Ok(())
    }
}

#[tokio::test]
async fn failed_archive_copy_is_not_published_or_routable() -> Result<()> {
    tracked(|controls| async move {
        let setup = setup::<RefCountedTurnPolicy>().await?;
        assert!(
            setup
                .manager
                .create_workspace(WorkspaceData {
                    archive: setup.root.path().join("missing.tar.gz"),
                })
                .await
                .is_err()
        );
        assert!(setup.database.workspace("1").await?.is_none());
        assert!(setup.manager.metadata("1").await.is_err());
        assert_eq!(controls.spawned.load(Ordering::SeqCst), 0);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_setup_is_not_published_or_routable() -> Result<()> {
    tracked(|controls| async move {
        let setup = setup::<RefCountedTurnPolicy>().await?;
        controls.respond(Err("injected setup failure".into()));
        assert!(
            setup
                .manager
                .create_workspace(WorkspaceData {
                    archive: setup.archive,
                })
                .await
                .unwrap_err()
                .to_string()
                .contains("injected setup failure")
        );
        assert!(controls.killed.load(Ordering::SeqCst));
        assert!(setup.database.workspace("1").await?.is_none());
        assert!(setup.manager.metadata("1").await.is_err());

        Ok(())
    })
    .await
}

#[tokio::test]
async fn successful_setup_publishes_and_routes_workspace() -> Result<()> {
    tracked(|_| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let record = manager.create_workspace(WorkspaceData { archive }).await?;

        assert_eq!(record.state, WorkspaceState::Live);
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Live);
        assert!(root.path().join("work").join(&record.id).is_dir());
        manager.close_workspace(&record.id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn turn_reference_count_hibernates_on_zero_and_restores_on_start() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let record = manager.create_workspace(WorkspaceData { archive }).await?;
        let directory = root.path().join("work").join(&record.id);
        let thread = invocations::thread(&database, &record.id).await?;

        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
        manager
            .execute(
                &record.id,
                invocations::request(&thread, shell("work")).await?,
            )
            .await?;
        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await?;
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Live);
        assert_eq!(
            checkpoint(&database, &record.id).await?,
            Some(WorkspaceCheckpoint {
                slot: CheckpointSlot::One,
                kind: CheckpointKind::Persist,
                generation: 1,
                through: 1,
            })
        );
        assert!(!controls.killed.load(Ordering::SeqCst));
        assert!(directory.join("runtime").is_dir());

        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await?;
        let checkpoint = slot(&root, &record.id, CheckpointSlot::Two);
        assert!(checkpoint.is_dir());
        assert_eq!(manifest_generation(&checkpoint)?, 2);
        assert!(controls.killed.load(Ordering::SeqCst));
        assert!(!directory.join("runtime").exists());
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Swapped);

        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
        assert!(directory.join("runtime").is_dir());
        assert!(checkpoint.is_dir());
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Live);
        assert_eq!(
            manager
                .execute(
                    &record.id,
                    invocations::request(&thread, shell("hello")).await?
                )
                .await?
                .output,
            "vm-1"
        );
        assert_eq!(
            manager.metadata(&record.id).await?.platform,
            "tracking-linux"
        );
        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await?;
        assert_eq!(
            manifest_generation(&slot(&root, &record.id, CheckpointSlot::One))?,
            3
        );
        assert!(!directory.join("runtime").exists());
        assert!(
            manager
                .hint(&record.id, WorkspaceHint::TurnFinished)
                .await
                .unwrap_err()
                .to_string()
                .contains("without an active turn")
        );
        manager.close_workspace(&record.id).await?;

        Ok(())
    })
    .await
}

/// The manager serializes `hint` and `close_workspace` on the same lock pair, so a hint
/// can never observe a workspace mid-teardown; it either runs entirely before the close or
/// entirely after it. A `TurnFinished` hint dispatched by a harness event callback races a
/// session stop closing the same workspace over independent HTTP requests, so the callback's
/// hint can lose that race and reach the manager after `close_workspace` already won it and
/// removed the entry. That must not be an error.
#[tokio::test]
async fn hint_for_an_already_closed_workspace_is_a_no_op() -> Result<()> {
    tracked(|_| async move {
        let Setup {
            root: _root,
            archive,
            manager,
            ..
        } = setup::<RefCountedTurnPolicy>().await?;
        let record = manager.create_workspace(WorkspaceData { archive }).await?;
        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;

        // Session stop wins the race and closes the workspace out from under the turn.
        manager.close_workspace(&record.id).await?;

        // The lagging TurnFinished hint from the harness event callback arrives after.
        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await?;
        manager.close_workspace(&record.id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn policy_can_hibernate_another_workspace_from_scope() -> Result<()> {
    tracked(|_| async move {
        let Setup {
            root: _root,
            archive,
            database,
            manager,
        } = setup::<EvictAnotherWorkspace>().await?;
        let first = manager
            .create_workspace(WorkspaceData {
                archive: archive.clone(),
            })
            .await?;
        let second = manager.create_workspace(WorkspaceData { archive }).await?;

        manager.hint(&first.id, WorkspaceHint::TurnFinished).await?;
        assert_eq!(state(&database, &first.id).await?, WorkspaceState::Live);
        assert!(matches!(
            state(&database, &second.id).await?,
            WorkspaceState::Swapped
        ));

        manager.hint(&second.id, WorkspaceHint::TurnStarted).await?;
        assert_eq!(state(&database, &second.id).await?, WorkspaceState::Live);
        manager.close_workspace(&first.id).await?;
        manager.close_workspace(&second.id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_hibernation_keeps_workspace_resident() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let record = manager.create_workspace(WorkspaceData { archive }).await?;
        let directory = root.path().join("work").join(&record.id);
        let thread = invocations::thread(&database, &record.id).await?;
        controls.fail_hibernate.store(true, Ordering::SeqCst);

        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
        let error = manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("injected hibernation failure"));
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Live);
        assert_eq!(checkpoint(&database, &record.id).await?, None);
        assert!(!controls.killed.load(Ordering::SeqCst));
        assert!(directory.join("runtime").is_dir());
        assert!(
            manager
                .hint(&record.id, WorkspaceHint::TurnFinished)
                .await
                .is_err(),
            "the failed hibernation must not make the completed turn active again"
        );
        let output = manager
            .execute(
                &record.id,
                invocations::request(&thread, shell("hello")).await?,
            )
            .await?;
        assert_eq!(output.exit_code, Some(0));
        assert_eq!(
            manager.metadata(&record.id).await?.platform,
            "tracking-linux"
        );

        controls.fail_hibernate.store(false, Ordering::SeqCst);
        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await?;
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Swapped);
        assert_eq!(
            checkpoint(&database, &record.id).await?,
            Some(WorkspaceCheckpoint {
                slot: CheckpointSlot::One,
                kind: CheckpointKind::Hibernate,
                generation: 1,
                through: 1,
            })
        );
        assert!(controls.killed.load(Ordering::SeqCst));
        assert!(!directory.join("runtime").exists());
        manager.close_workspace(&record.id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn cancelled_hibernation_keeps_workspace_resident() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let manager = Arc::new(manager);
        let record = manager.create_workspace(WorkspaceData { archive }).await?;
        let directory = root.path().join("work").join(&record.id);
        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
        controls.block_hibernate.store(true, Ordering::SeqCst);

        let hint = tokio::spawn(CONTROLS.scope(controls.clone(), {
            let manager = manager.clone();
            let id = record.id.clone();
            async move { manager.hint(&id, WorkspaceHint::TurnFinished).await }
        }));
        controls.blocked.notified().await;
        hint.abort();
        assert!(hint.await.unwrap_err().is_cancelled());
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Live);
        assert!(!controls.killed.load(Ordering::SeqCst));
        assert!(directory.join("runtime").is_dir());
        assert!(slot(&root, &record.id, CheckpointSlot::One).is_dir());
        assert_eq!(checkpoint(&database, &record.id).await?, None);
        assert_eq!(
            manager.metadata(&record.id).await?.platform,
            "tracking-linux"
        );

        controls.block_hibernate.store(false, Ordering::SeqCst);
        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await?;
        assert!(matches!(
            state(&database, &record.id).await?,
            WorkspaceState::Swapped
        ));
        assert!(controls.killed.load(Ordering::SeqCst));
        assert!(!directory.join("runtime").exists());
        manager.close_workspace(&record.id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn cancelled_restore_keeps_workspace_hibernated() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let manager = Arc::new(manager);
        let record = manager.create_workspace(WorkspaceData { archive }).await?;
        let directory = root.path().join("work").join(&record.id);
        let checkpoint = slot(&root, &record.id, CheckpointSlot::One);
        manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await?;
        controls.block_restore.store(true, Ordering::SeqCst);

        let hint = tokio::spawn(CONTROLS.scope(controls.clone(), {
            let manager = manager.clone();
            let id = record.id.clone();
            async move { manager.hint(&id, WorkspaceHint::TurnStarted).await }
        }));
        controls.blocked.notified().await;
        hint.abort();
        assert!(hint.await.unwrap_err().is_cancelled());
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Swapped);
        assert!(checkpoint.is_dir());

        controls.block_restore.store(false, Ordering::SeqCst);
        assert_eq!(
            manager.metadata(&record.id).await?.platform,
            "tracking-linux"
        );
        assert_eq!(state(&database, &record.id).await?, WorkspaceState::Live);
        assert!(checkpoint.is_dir());
        assert!(directory.join("runtime").is_dir());
        manager.close_workspace(&record.id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn database_publication_failure_tears_down_initialized_vm() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        database
            .create_workspace(WorkspaceRecord {
                id: "1".into(),
                state: WorkspaceState::Live,
            })
            .await?;

        let error = manager
            .create_workspace(WorkspaceData { archive })
            .await
            .unwrap_err();

        assert!(error.to_string().contains("UNIQUE constraint failed"));
        assert!(controls.killed.load(Ordering::SeqCst));
        assert!(manager.metadata("1").await.is_err());
        assert!(root.path().join("work/1/workspace.tar.gz").is_file());
        assert!(root.path().join("work/1/runtime").is_dir());

        Ok(())
    })
    .await
}

#[tokio::test]
async fn manager_routes_independent_workspaces() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let database_path = root.path().join("db.sqlite");
        let first = manager
            .create_workspace(WorkspaceData {
                archive: archive.clone(),
            })
            .await?;
        let second = manager.create_workspace(WorkspaceData { archive }).await?;
        assert_ne!(first.id, second.id);
        let first_thread = invocations::thread(&database, &first.id).await?;
        let second_thread = invocations::thread(&database, &second.id).await?;
        let tool = || shell("hello");
        assert_eq!(
            manager
                .execute(
                    &first.id,
                    invocations::request(&first_thread, tool()).await?
                )
                .await?
                .output,
            "vm-1"
        );
        controls.respond(output("", "command failed", 7));
        let nonzero = manager
            .execute(
                &first.id,
                invocations::request(&first_thread, tool()).await?,
            )
            .await?;
        assert_eq!(nonzero.exit_code, Some(7));
        assert_eq!(nonzero.output, "command failed");
        controls.respond(Err("transport failed".into()));
        assert!(
            manager
                .execute(
                    &first.id,
                    invocations::request(&first_thread, tool()).await?
                )
                .await
                .is_err()
        );
        assert_eq!(
            manager
                .execute(
                    &second.id,
                    invocations::request(&second_thread, tool()).await?
                )
                .await?
                .output,
            "vm-2"
        );
        let calls = tool_calls(&database_path, &first.id)?;
        assert_eq!(calls.len(), 3);
        assert_eq!(
            (calls[0].number, calls[1].number, calls[2].number),
            (1, 2, 3)
        );
        assert_eq!(through(&database, &first.id).await?, None);
        assert_eq!(calls[0].call, tool());
        assert_eq!(calls[0].analysis, analyze(&tool()));
        assert_eq!(tool_calls(&database_path, &second.id)?[0].number, 1);

        let metadata = manager.metadata(&first.id).await?;
        assert_eq!(metadata.platform, "tracking-linux");
        assert!(metadata.is_git_repo);
        let directory = root.path().join("work").join(&first.id);
        assert!(directory.join("runtime").is_dir());
        manager.close_workspace(&first.id).await?;
        manager.close_workspace(&first.id).await?;
        assert!(manager.metadata(&first.id).await.is_err());
        assert_eq!(tool_calls(&database_path, &first.id)?.len(), 3);
        assert_eq!(
            std::fs::read(directory.join("workspace.tar.gz"))?,
            b"archive fixture"
        );
        assert!(
            manager
                .execute(
                    &first.id,
                    invocations::request(&first_thread, tool()).await?
                )
                .await
                .is_err()
        );
        manager.close_workspace(&second.id).await?;
        drop(manager);
        assert!(directory.join("runtime").is_dir());
        assert!(directory.join("workspace.tar.gz").is_file());

        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_file_operations_report_output_and_errors() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root: _root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let record = manager.create_workspace(WorkspaceData { archive }).await?;
        let thread = invocations::thread(&database, &record.id).await?;
        let read = WorkspaceOperation::ReadFile(ReadFile {
            path: "file".into(),
            options: Default::default(),
        });

        controls.respond(output("two\r\nthree\nfour", "", 0));
        let result = manager
            .execute(
                &record.id,
                invocations::request(&thread, read.clone()).await?,
            )
            .await?;
        assert_eq!(result.output, "two\r\nthree\nfour");
        assert_eq!(result.exit_code, Some(0));
        controls.respond(output("partial\n", "read failed", 1));
        assert!(
            manager
                .execute(&record.id, invocations::request(&thread, read).await?)
                .await
                .unwrap_err()
                .to_string()
                .contains("read failed")
        );
        manager.close_workspace(&record.id).await?;

        Ok(())
    })
    .await
}

fn read_file(path: &str, offset: FileOffset, limit: Option<usize>) -> WorkspaceOperation {
    WorkspaceOperation::ReadFile(ReadFile {
        path: path.into(),
        options: ReadFileOptions { offset, limit },
    })
}

fn write_file(path: &str, content: &str, append: bool) -> WorkspaceOperation {
    WorkspaceOperation::WriteFile(WriteFile {
        path: path.into(),
        content: content.into(),
        options: WriteFileOptions {
            append,
            create_parents: false,
        },
    })
}

/// A created workspace, hibernated with `notes.txt` in its checkpoint's workspace disk.
async fn hibernated(
    controls: &TrackingControls,
    manager: &LocalWorkspaceManager<TrackingVm>,
    archive: PathBuf,
) -> Result<String> {
    controls.disk.lock().unwrap().extend([
        ("/".into(), OfflineFile::Directory),
        (
            "/notes.txt".into(),
            OfflineFile::Regular(b"one\ntwo\nthree\n".to_vec()),
        ),
    ]);
    let record = manager.create_workspace(WorkspaceData { archive }).await?;
    manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
    manager
        .hint(&record.id, WorkspaceHint::TurnFinished)
        .await?;
    controls.commands.lock().unwrap().clear();

    Ok(record.id)
}

#[tokio::test]
async fn hibernated_file_tools_are_served_offline() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let id = hibernated(&controls, &manager, archive).await?;
        let thread = invocations::thread(&database, &id).await?;
        let execute = async |operation| {
            manager
                .execute(&id, invocations::request(&thread, operation).await?)
                .await
        };

        let read = read_file("notes.txt", FileOffset::Start(1), Some(1));
        assert_eq!(execute(read.clone()).await?.output, "two\n");
        let reads = controls.disk_reads.load(Ordering::SeqCst);
        assert_eq!(execute(read).await?.output, "two\n");
        assert_eq!(controls.disk_reads.load(Ordering::SeqCst), reads);

        let written = execute(write_file("notes.txt", "four\n", true)).await?;
        assert_eq!((written.output.as_str(), written.exit_code), ("", Some(0)));
        execute(write_file("new.txt", "fresh", false)).await?;
        assert_eq!(
            execute(read_file("notes.txt", FileOffset::End(-2), None))
                .await?
                .output,
            "three\nfour\n"
        );
        assert_eq!(
            execute(read_file("new.txt", FileOffset::Start(0), None))
                .await?
                .output,
            "fresh"
        );
        let missing = execute(read_file("absent", FileOffset::Start(0), None)).await;
        assert!(format!("{:#}", missing.unwrap_err()).contains("No such file or directory"));
        let directory = execute(write_file("", "x", false)).await;
        assert!(format!("{:#}", directory.unwrap_err()).contains("Is a directory"));

        assert_eq!(controls.restored.load(Ordering::SeqCst), 0);
        assert!(controls.commands.lock().unwrap().is_empty());
        assert!(matches!(
            state(&database, &id).await?,
            WorkspaceState::Swapped
        ));
        assert_eq!(tool_calls(&root.path().join("db.sqlite"), &id)?.len(), 8);
        assert_eq!(through(&database, &id).await?, Some(0));
        assert_eq!(
            *controls.opened.lock().unwrap(),
            [slot(&root, &id, CheckpointSlot::One)]
        );
        manager.close_workspace(&id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn wake_replays_offline_writes_before_the_next_operation() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let id = hibernated(&controls, &manager, archive).await?;
        let thread = invocations::thread(&database, &id).await?;
        let execute = async |operation| {
            manager
                .execute(&id, invocations::request(&thread, operation).await?)
                .await
        };
        execute(write_file("new.txt", "first\n", false)).await?;
        execute(write_file("new.txt", "second\n", true)).await?;

        assert_eq!(execute(shell("cat new.txt")).await?.output, "vm-1");
        assert_eq!(controls.restored.load(Ordering::SeqCst), 1);
        let commands = controls.commands.lock().unwrap().clone();
        assert_eq!(commands.len(), 3);
        assert_eq!(
            commands[0],
            ("cat > '/workspace/new.txt'".into(), "first\n".into())
        );
        assert_eq!(
            commands[1],
            ("cat >> '/workspace/new.txt'".into(), "second\n".into())
        );
        assert!(commands[2].0.ends_with("sh -c 'cat new.txt'"));
        let calls = tool_calls(&root.path().join("db.sqlite"), &id)?;
        assert_eq!(calls.len(), 3);
        assert_eq!(through(&database, &id).await?, Some(0));

        // Both buffers are cleared: the next checkpoint is read afresh, without replayed writes.
        manager.hint(&id, WorkspaceHint::TurnStarted).await?;
        manager.hint(&id, WorkspaceHint::TurnFinished).await?;
        assert_eq!(through(&database, &id).await?, Some(3));
        let reads = controls.disk_reads.load(Ordering::SeqCst);
        let replayed = execute(read_file("new.txt", FileOffset::Start(0), None)).await;
        assert!(format!("{:#}", replayed.unwrap_err()).contains("No such file or directory"));
        assert!(controls.disk_reads.load(Ordering::SeqCst) > reads);
        assert_eq!(controls.commands.lock().unwrap().len(), 3);
        assert_eq!(
            controls.opened.lock().unwrap().last(),
            Some(&slot(&root, &id, CheckpointSlot::Two))
        );
        manager.close_workspace(&id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn restore_replays_only_accepted_writes_recorded_in_the_database() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root: _root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let id = hibernated(&controls, &manager, archive).await?;
        let thread = invocations::thread(&database, &id).await?;
        let execute = async |operation| {
            manager
                .execute(&id, invocations::request(&thread, operation).await?)
                .await
        };
        execute(write_file("new.txt", "kept", false)).await?;
        assert!(execute(write_file("", "rejected", false)).await.is_err());
        let workspace = database
            .workspace(&id)
            .await?
            .context("Workspace missing")?;
        let pending = workspace.pending_tool_calls().await?;
        assert_eq!(
            pending.iter().map(|call| call.number).collect::<Vec<_>>(),
            [1]
        );

        execute(write_file("/etc/motd", "hello", false)).await?;
        let commands = controls.commands.lock().unwrap().clone();
        assert_eq!(
            commands,
            [
                ("cat > '/workspace/new.txt'".into(), "kept".into()),
                ("cat > '/etc/motd'".into(), "hello".into()),
            ]
        );
        let pending = workspace.pending_tool_calls().await?;
        assert_eq!(
            pending.iter().map(|call| call.number).collect::<Vec<_>>(),
            [1, 3]
        );

        manager.hint(&id, WorkspaceHint::TurnStarted).await?;
        manager.hint(&id, WorkspaceHint::TurnFinished).await?;
        assert_eq!(through(&database, &id).await?, Some(3));
        assert!(workspace.pending_tool_calls().await?.is_empty());
        controls.commands.lock().unwrap().clear();
        manager.metadata(&id).await?;
        assert!(
            controls
                .commands
                .lock()
                .unwrap()
                .iter()
                .all(|(command, _)| !command.starts_with("cat >"))
        );
        manager.close_workspace(&id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_replay_keeps_remaining_writes_buffered() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root: _root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let id = hibernated(&controls, &manager, archive).await?;
        let thread = invocations::thread(&database, &id).await?;
        let execute = async |operation| {
            manager
                .execute(&id, invocations::request(&thread, operation).await?)
                .await
        };
        execute(write_file("a.txt", "a", false)).await?;
        execute(write_file("b.txt", "b", false)).await?;
        execute(write_file("c.txt", "c", false)).await?;

        controls.respond(output("", "", 0));
        controls.respond(Err("disk full".into()));
        let error = format!("{:#}", execute(shell("true")).await.unwrap_err());
        assert!(error.contains("Replay offline write to b.txt; 2 operations remain buffered"));
        assert!(error.contains("disk full"));
        assert_eq!(state(&database, &id).await?, WorkspaceState::Live);
        assert_eq!(through(&database, &id).await?, Some(0));

        // Any later operation, including metadata, retries the remaining writes first.
        controls.commands.lock().unwrap().clear();
        manager.metadata(&id).await?;
        let commands = controls.commands.lock().unwrap().clone();
        assert_eq!(commands[0].0, "cat > '/workspace/b.txt'");
        assert_eq!(commands[1].0, "cat > '/workspace/c.txt'");
        assert_eq!(through(&database, &id).await?, Some(0));
        assert_eq!(controls.restored.load(Ordering::SeqCst), 1);
        manager.hint(&id, WorkspaceHint::TurnStarted).await?;
        manager.hint(&id, WorkspaceHint::TurnFinished).await?;
        assert_eq!(through(&database, &id).await?, Some(4));
        manager.close_workspace(&id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn file_tools_outside_the_workspace_wake_the_vm() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root: _root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let id = hibernated(&controls, &manager, archive).await?;
        let thread = invocations::thread(&database, &id).await?;
        let read = read_file("/etc/hostname", FileOffset::Start(0), None);

        let output = manager
            .execute(&id, invocations::request(&thread, read).await?)
            .await?;
        assert_eq!(output.output, "vm-1");
        assert_eq!(controls.restored.load(Ordering::SeqCst), 1);
        assert_eq!(controls.disk_reads.load(Ordering::SeqCst), 0);
        assert_eq!(
            controls.commands.lock().unwrap()[0].0,
            "cat < '/etc/hostname'"
        );
        assert_eq!(state(&database, &id).await?, WorkspaceState::Live);
        manager.close_workspace(&id).await?;

        Ok(())
    })
    .await
}

fn manifest_generation(slot: &Path) -> Result<u64> {
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(slot.join("manifest.json"))?)?;

    manifest["generation"]
        .as_u64()
        .context("Missing generation")
}

#[tokio::test]
async fn checkpoints_alternate_slots_and_restore_keeps_the_committed_slot() -> Result<()> {
    tracked(|_| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let id = manager
            .create_workspace(WorkspaceData { archive })
            .await?
            .id;
        let thread = invocations::thread(&database, &id).await?;
        let (one, two) = (
            slot(&root, &id, CheckpointSlot::One),
            slot(&root, &id, CheckpointSlot::Two),
        );
        let turn = async || -> Result<()> {
            manager.hint(&id, WorkspaceHint::TurnStarted).await?;
            manager
                .execute(&id, invocations::request(&thread, shell("true")).await?)
                .await?;
            manager.hint(&id, WorkspaceHint::TurnFinished).await
        };

        turn().await?;
        assert_eq!(
            checkpoint(&database, &id).await?,
            Some(WorkspaceCheckpoint {
                slot: CheckpointSlot::One,
                kind: CheckpointKind::Hibernate,
                generation: 1,
                through: 1,
            })
        );
        assert_eq!(manifest_generation(&one)?, 1);
        assert!(!two.exists());

        turn().await?;
        assert_eq!(
            checkpoint(&database, &id).await?,
            Some(WorkspaceCheckpoint {
                slot: CheckpointSlot::Two,
                kind: CheckpointKind::Hibernate,
                generation: 2,
                through: 2,
            })
        );
        assert_eq!(manifest_generation(&one)?, 1);
        assert_eq!(manifest_generation(&two)?, 2);

        turn().await?;
        assert_eq!(
            checkpoint(&database, &id).await?,
            Some(WorkspaceCheckpoint {
                slot: CheckpointSlot::One,
                kind: CheckpointKind::Hibernate,
                generation: 3,
                through: 3,
            })
        );
        assert_eq!(manifest_generation(&one)?, 3);
        manager.close_workspace(&id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn crash_before_the_flip_keeps_the_previous_slot_and_the_garbage_is_cleared() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let manager = Arc::new(manager);
        let id = manager
            .create_workspace(WorkspaceData { archive })
            .await?
            .id;
        let thread = invocations::thread(&database, &id).await?;
        manager.hint(&id, WorkspaceHint::TurnStarted).await?;
        manager.hint(&id, WorkspaceHint::TurnFinished).await?;
        manager.hint(&id, WorkspaceHint::TurnStarted).await?;
        manager
            .execute(&id, invocations::request(&thread, shell("true")).await?)
            .await?;
        controls.block_hibernate.store(true, Ordering::SeqCst);

        let hint = tokio::spawn(CONTROLS.scope(controls.clone(), {
            let manager = manager.clone();
            let id = id.clone();
            async move { manager.hint(&id, WorkspaceHint::TurnFinished).await }
        }));
        controls.blocked.notified().await;
        hint.abort();
        assert!(hint.await.unwrap_err().is_cancelled());

        let garbage = slot(&root, &id, CheckpointSlot::Two);
        assert_eq!(manifest_generation(&garbage)?, 2);
        std::fs::write(garbage.join("garbage"), b"partial")?;
        let reopened = Database::new(SqliteStore::open(root.path().join("db.sqlite")).await?);
        let committed = Some(WorkspaceCheckpoint {
            slot: CheckpointSlot::One,
            kind: CheckpointKind::Hibernate,
            generation: 1,
            through: 0,
        });
        assert_eq!(checkpoint(&reopened, &id).await?, committed);

        controls.block_hibernate.store(false, Ordering::SeqCst);
        manager.hint(&id, WorkspaceHint::TurnStarted).await?;
        manager.hint(&id, WorkspaceHint::TurnFinished).await?;
        assert!(!garbage.join("garbage").exists());
        let committed = Some(WorkspaceCheckpoint {
            slot: CheckpointSlot::Two,
            kind: CheckpointKind::Hibernate,
            generation: 2,
            through: 1,
        });
        assert_eq!(checkpoint(&reopened, &id).await?, committed);
        manager
            .execute(
                &id,
                invocations::request(&thread, read_file("notes.txt", FileOffset::Start(0), None))
                    .await?,
            )
            .await
            .unwrap_err();
        assert_eq!(*controls.opened.lock().unwrap(), [garbage]);
        manager.close_workspace(&id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_slot_whose_generation_disagrees_with_the_database_is_rejected() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root,
            archive,
            database,
            manager,
        } = setup::<RefCountedTurnPolicy>().await?;
        let id = hibernated(&controls, &manager, archive).await?;
        let thread = invocations::thread(&database, &id).await?;
        std::fs::write(
            slot(&root, &id, CheckpointSlot::One).join("manifest.json"),
            manifest(CheckpointKind::Hibernate, 7),
        )?;
        let expected = "holds generation 7, but the database expects generation 1";

        let read = read_file("notes.txt", FileOffset::Start(0), None);
        let offline = manager
            .execute(&id, invocations::request(&thread, read).await?)
            .await
            .unwrap_err();
        assert!(format!("{offline:#}").contains(expected), "{offline:#}");
        let restore = manager.metadata(&id).await.unwrap_err();
        assert!(format!("{restore:#}").contains(expected), "{restore:#}");
        assert_eq!(state(&database, &id).await?, WorkspaceState::Swapped);
        assert_eq!(controls.restored.load(Ordering::SeqCst), 0);
        assert!(controls.opened.lock().unwrap().is_empty());
        manager.close_workspace(&id).await?;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn buffered_writes_become_durable_only_after_replay_and_the_next_checkpoint() -> Result<()> {
    tracked(|controls| async move {
        let Setup {
            root: _root,
            archive,
            database,
            manager,
        } = setup::<EvictAnotherWorkspace>().await?;
        controls
            .disk
            .lock()
            .unwrap()
            .insert("/".into(), OfflineFile::Directory);
        let id = manager
            .create_workspace(WorkspaceData {
                archive: archive.clone(),
            })
            .await?
            .id;
        let other = manager
            .create_workspace(WorkspaceData { archive })
            .await?
            .id;
        let thread = invocations::thread(&database, &id).await?;
        let execute = async |operation| {
            manager
                .execute(&id, invocations::request(&thread, operation).await?)
                .await
        };
        manager.hint(&other, WorkspaceHint::TurnFinished).await?;
        assert_eq!(through(&database, &id).await?, Some(0));

        execute(write_file("a.txt", "a", false)).await?;
        execute(write_file("b.txt", "b", false)).await?;
        controls.respond(Err("disk full".into()));
        assert!(execute(shell("true")).await.is_err());
        assert_eq!(through(&database, &id).await?, Some(0));

        manager.hint(&other, WorkspaceHint::TurnFinished).await?;
        assert_eq!(
            checkpoint(&database, &id).await?,
            Some(WorkspaceCheckpoint {
                slot: CheckpointSlot::Two,
                kind: CheckpointKind::Hibernate,
                generation: 2,
                through: 0,
            })
        );

        execute(shell("true")).await?;
        assert_eq!(through(&database, &id).await?, Some(0));
        manager.hint(&other, WorkspaceHint::TurnFinished).await?;
        assert_eq!(through(&database, &id).await?, Some(4));
        manager.close_workspace(&id).await?;
        manager.close_workspace(&other).await?;

        Ok(())
    })
    .await
}
