use super::invocations;

use std::{
    collections::HashMap,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use haas::{
    database::{Database, SqliteStore, WorkspaceRecord, WorkspaceState},
    tools::{Shell, WorkspaceOperation, analyze},
    workspace::{
        LocalWorkspaceManager, OfflineDisk, ResidencyAction, Vm, WorkspaceConfig, WorkspaceData,
        WorkspaceHint, WorkspaceManager, WorkspaceResidency, WorkspaceResidencyPolicy,
        WorkspaceResidencySource,
        qemu::{CommandOutput, ImageMetadata},
        scripted::{Request, Response, Scenario, ScriptedOfflineDisk, ScriptedVm, Sequence, Step},
    },
};

fn exec(command: &str, stdout: &str) -> Step {
    Step {
        request: Request::Exec {
            command: command.into(),
            stdin: vec![],
            timeout: None,
        },
        result: Response::Output {
            stdout: stdout.into(),
            stderr: String::new(),
            exit_code: 0,
        },
    }
}

fn scenario(steps: Vec<Step>) -> Scenario {
    Scenario {
        version: 1,
        files: Default::default(),
        platform: "scripted-linux".into(),
        sequences: vec![Sequence {
            name: "main".into(),
            steps,
        }],
    }
}

fn setup_steps(archive: &[u8]) -> Vec<Step> {
    vec![
        exec("command -v git", "/usr/bin/git\n"),
        exec(
            "doas -n mkdir -p /workspace /workspace-input && doas -n chown \"$(id -u):$(id -g)\" /workspace /workspace-input",
            "",
        ),
        Step {
            request: Request::Upload {
                destination: "/workspace-input/workspace.tar.gz".into(),
                content: archive.to_vec(),
            },
            result: Response::Uploaded,
        },
        exec(
            "tar -xzf /workspace-input/workspace.tar.gz -C /workspace",
            "",
        ),
    ]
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
                        && workspace.residency() == Some(WorkspaceResidency::Resident)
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

#[derive(Clone)]
struct TrackingConfig {
    killed: Arc<AtomicBool>,
}

struct TrackingVm {
    killed: Arc<AtomicBool>,
}

#[async_trait]
impl Vm for TrackingVm {
    type Config = TrackingConfig;
    type OfflineDisk = ScriptedOfflineDisk;

    async fn persist(&self, _checkpoint: &Path) -> Result<()> {
        bail!("unused")
    }

    async fn hibernate(self, _checkpoint: &Path) -> Result<()> {
        bail!("unused")
    }

    async fn restore(_checkpoint: &Path, _work_dir: &Path) -> Result<Self> {
        bail!("unused")
    }

    async fn open_offline_disk(_checkpoint: &Path) -> Result<Self::OfflineDisk> {
        bail!("unused")
    }

    async fn spawn(config: Self::Config, work_dir: &Path) -> Result<(Self, ImageMetadata)> {
        tokio::fs::create_dir(work_dir).await?;

        Ok((
            Self {
                killed: config.killed,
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
        _command: &str,
        _input: &[u8],
        _timeout: Option<Duration>,
    ) -> Result<CommandOutput> {
        Ok(CommandOutput {
            stdout: "/usr/bin/git\n".into(),
            stderr: String::new(),
            exit_code: 0,
        })
    }

    async fn scp_to(&self, source: &Path, _destination: &str) -> Result<()> {
        tokio::fs::read(source).await?;

        Ok(())
    }

    async fn kill(self) -> Result<()> {
        self.killed.store(true, Ordering::SeqCst);

        Ok(())
    }
}

#[tokio::test]
async fn exact_matching_does_not_advance_on_mismatch() -> Result<()> {
    let mut step = exec("write", "done");
    step.request = Request::Exec {
        command: "write".into(),
        stdin: vec![0, 255],
        timeout: Some(Duration::from_millis(13)),
    };
    let vm = ScriptedVm::new(scenario(vec![step]))?;
    assert!(vm.exec("write").await.is_err());
    assert!(vm.exec_with_input("write", &[0, 255], None).await.is_err());
    assert!(
        vm.exec_with_input("wrong", &[0, 255], Some(Duration::from_millis(13)))
            .await
            .is_err()
    );
    assert!(vm.assert_finished().await.is_err());
    assert_eq!(
        vm.exec_with_input("write", &[0, 255], Some(Duration::from_millis(13)))
            .await?
            .stdout,
        "done"
    );
    vm.assert_finished().await?;
    assert!(vm.exec("write").await.is_err());

    Ok(())
}

#[tokio::test]
async fn sequences_interleave_and_ambiguous_matches_fail() -> Result<()> {
    let mut fixture = scenario(vec![exec("a", ""), exec("b", "")]);
    fixture.sequences.push(Sequence {
        name: "other".into(),
        steps: vec![exec("c", "")],
    });
    let vm = ScriptedVm::new(fixture.clone())?;
    assert!(vm.exec("b").await.is_err());
    vm.exec("a").await?;
    vm.exec("c").await?;
    vm.exec("b").await?;
    vm.assert_finished().await?;

    fixture.sequences[1].steps[0] = exec("a", "");
    let vm = ScriptedVm::new(fixture)?;
    assert!(
        vm.exec("a")
            .await
            .unwrap_err()
            .to_string()
            .contains("Ambiguous")
    );
    assert!(
        vm.exec("a")
            .await
            .unwrap_err()
            .to_string()
            .contains("Ambiguous")
    );

    Ok(())
}

#[tokio::test]
async fn task_failure_and_injected_error_are_distinct_consumed_results() -> Result<()> {
    let mut failed = exec("false", "");
    failed.result = Response::Output {
        stdout: String::new(),
        stderr: "failure".into(),
        exit_code: 7,
    };
    let mut broken = exec("disconnect", "");
    broken.result = Response::Error {
        message: "connection lost".into(),
    };
    let vm = ScriptedVm::new(scenario(vec![failed, broken]))?;
    assert_eq!(vm.exec("false").await?.exit_code, 7);
    assert!(
        vm.exec("disconnect")
            .await
            .unwrap_err()
            .to_string()
            .contains("connection lost")
    );
    vm.assert_finished().await?;

    Ok(())
}

#[tokio::test]
async fn concurrent_calls_consume_each_step_once() -> Result<()> {
    let vm = ScriptedVm::new(scenario(vec![exec("once", "ok")]))?;
    let (a, b) = tokio::join!(vm.exec("once"), vm.exec("once"));
    assert_ne!(a.is_ok(), b.is_ok());
    vm.assert_finished().await?;

    Ok(())
}

#[tokio::test]
async fn upload_matches_contents_and_destination() -> Result<()> {
    let root = tempfile::tempdir()?;
    let source = root.path().join("input");
    std::fs::write(&source, [0, 255])?;
    let vm = ScriptedVm::new(scenario(vec![Step {
        request: Request::Upload {
            destination: "/input".into(),
            content: vec![0, 255],
        },
        result: Response::Uploaded,
    }]))?;
    assert!(vm.scp_to(&source, "/wrong").await.is_err());
    std::fs::write(&source, [0])?;
    assert!(vm.scp_to(&source, "/input").await.is_err());
    std::fs::write(&source, [0, 255])?;
    vm.scp_to(&source, "/input").await?;
    vm.assert_finished().await?;

    Ok(())
}

#[tokio::test]
async fn json_loading_roundtrip_and_validation() -> Result<()> {
    let json = include_str!("fixtures/scripted_vm.json");
    let fixture = Scenario::from_json(json)?;
    let root = tempfile::tempdir()?;
    let path = root.path().join("scenario.json");
    std::fs::write(&path, fixture.to_json()?)?;
    let vm = ScriptedVm::new(Scenario::load(&path).await?)?;
    assert_eq!(vm.exec("echo hello").await?.stdout, "hello\n");
    vm.assert_finished().await?;
    assert!(Scenario::from_json(&json.replace("\"version\": 1", "\"version\": 2")).is_err());
    assert!(Scenario::from_json(&json.replace("\"command\"", "\"typo\"")).is_err());
    let mut invalid = fixture.clone();
    invalid.sequences.push(invalid.sequences[0].clone());
    assert!(ScriptedVm::new(invalid).is_err());
    let mut invalid = fixture;
    invalid.sequences[0].steps[0].result = Response::Uploaded;
    assert!(
        ScriptedVm::spawn(invalid, &root.path().join("invalid"))
            .await
            .is_err()
    );

    Ok(())
}

#[tokio::test]
async fn failed_archive_copy_is_not_published_or_routable() -> Result<()> {
    let root = tempfile::tempdir()?;
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let manager = LocalWorkspaceManager::<ScriptedVm>::new(
        database.clone(),
        root.path().join("work"),
        WorkspaceConfig {
            vm: scenario(Vec::new()),
        },
    )?;

    assert!(
        manager
            .create_workspace(WorkspaceData {
                archive: root.path().join("missing.tar.gz"),
            })
            .await
            .is_err()
    );
    assert!(database.workspace("1").await?.is_none());
    assert!(manager.metadata("1").await.is_err());

    Ok(())
}

#[tokio::test]
async fn failed_setup_is_not_published_or_routable() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("input.tar.gz");
    std::fs::write(&archive, b"archive fixture")?;
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let manager = LocalWorkspaceManager::<ScriptedVm>::new(
        database.clone(),
        root.path().join("work"),
        WorkspaceConfig {
            vm: scenario(vec![Step {
                request: Request::Exec {
                    command: "command -v git".into(),
                    stdin: vec![],
                    timeout: None,
                },
                result: Response::Error {
                    message: "injected setup failure".into(),
                },
            }]),
        },
    )?;

    assert!(
        manager
            .create_workspace(WorkspaceData { archive })
            .await
            .unwrap_err()
            .to_string()
            .contains("injected setup failure")
    );
    assert!(database.workspace("1").await?.is_none());
    assert!(manager.metadata("1").await.is_err());

    Ok(())
}

#[tokio::test]
async fn successful_setup_publishes_and_routes_workspace() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("input.tar.gz");
    std::fs::write(&archive, b"archive fixture")?;
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let manager = LocalWorkspaceManager::<ScriptedVm>::new(
        database.clone(),
        root.path().join("work"),
        WorkspaceConfig {
            vm: scenario(setup_steps(b"archive fixture")),
        },
    )?;

    let record = manager.create_workspace(WorkspaceData { archive }).await?;

    assert_eq!(record.state, WorkspaceState::Live);
    assert_eq!(
        database
            .workspace(&record.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Live
    );
    assert!(root.path().join("work").join(&record.id).is_dir());
    manager.close_workspace(&record.id).await?;

    Ok(())
}

#[tokio::test]
async fn turn_reference_count_hibernates_on_zero_and_restores_on_start() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("input.tar.gz");
    std::fs::write(&archive, b"archive fixture")?;
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let manager = LocalWorkspaceManager::<ScriptedVm>::new(
        database.clone(),
        root.path().join("work"),
        WorkspaceConfig {
            vm: scenario(setup_steps(b"archive fixture")),
        },
    )?;
    let record = manager.create_workspace(WorkspaceData { archive }).await?;
    let directory = root.path().join("work").join(&record.id);

    manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
    manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
    manager
        .hint(&record.id, WorkspaceHint::TurnFinished)
        .await?;
    assert_eq!(
        database
            .workspace(&record.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Live
    );

    manager
        .hint(&record.id, WorkspaceHint::TurnFinished)
        .await?;
    let checkpoint = directory.join("checkpoint");
    assert!(checkpoint.join("scripted.json").is_file());
    assert!(!directory.join("runtime").exists());
    assert_eq!(
        database
            .workspace(&record.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Swapped {
            path: checkpoint.clone()
        }
    );

    manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
    assert!(directory.join("runtime").is_dir());
    assert!(!checkpoint.exists());
    assert_eq!(
        database
            .workspace(&record.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Live
    );
    manager
        .hint(&record.id, WorkspaceHint::TurnFinished)
        .await?;
    assert!(checkpoint.join("scripted.json").is_file());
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
}

#[tokio::test]
async fn policy_can_hibernate_another_workspace_from_scope() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("input.tar.gz");
    std::fs::write(&archive, b"archive fixture")?;
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let manager = LocalWorkspaceManager::<ScriptedVm, EvictAnotherWorkspace>::new(
        database.clone(),
        root.path().join("work"),
        WorkspaceConfig {
            vm: scenario(setup_steps(b"archive fixture")),
        },
    )?;
    let first = manager
        .create_workspace(WorkspaceData {
            archive: archive.clone(),
        })
        .await?;
    let second = manager.create_workspace(WorkspaceData { archive }).await?;

    manager.hint(&first.id, WorkspaceHint::TurnFinished).await?;
    assert_eq!(
        database
            .workspace(&first.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Live
    );
    assert!(matches!(
        database
            .workspace(&second.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Swapped { .. }
    ));

    manager.hint(&second.id, WorkspaceHint::TurnStarted).await?;
    assert_eq!(
        database
            .workspace(&second.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Live
    );
    manager.close_workspace(&first.id).await?;
    manager.close_workspace(&second.id).await?;
    Ok(())
}

#[tokio::test]
async fn failed_hibernation_removes_workspace_from_working_set() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("input.tar.gz");
    std::fs::write(&archive, b"archive fixture")?;
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let manager = LocalWorkspaceManager::<ScriptedVm>::new(
        database.clone(),
        root.path().join("work"),
        WorkspaceConfig {
            vm: scenario(setup_steps(b"archive fixture")),
        },
    )?;
    let record = manager.create_workspace(WorkspaceData { archive }).await?;
    let directory = root.path().join("work").join(&record.id);
    std::fs::create_dir_all(directory.join("checkpoint"))?;

    manager.hint(&record.id, WorkspaceHint::TurnStarted).await?;
    assert!(
        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await
            .is_err()
    );
    assert_eq!(
        database
            .workspace(&record.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Live
    );
    assert!(
        manager
            .hint(&record.id, WorkspaceHint::TurnFinished)
            .await
            .is_err(),
        "the failed hibernation must not make the completed turn active again"
    );

    assert!(
        manager
            .hint(&record.id, WorkspaceHint::TurnStarted)
            .await
            .unwrap_err()
            .to_string()
            .contains("Unknown workspace")
    );
    manager.close_workspace(&record.id).await?;

    Ok(())
}

#[tokio::test]
async fn database_publication_failure_tears_down_initialized_vm() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("input.tar.gz");
    std::fs::write(&archive, b"archive fixture")?;
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    database
        .create_workspace(WorkspaceRecord {
            id: "1".into(),
            state: WorkspaceState::Live,
        })
        .await?;
    let killed = Arc::new(AtomicBool::new(false));
    let manager = LocalWorkspaceManager::<TrackingVm>::new(
        database,
        root.path().join("work"),
        WorkspaceConfig {
            vm: TrackingConfig {
                killed: killed.clone(),
            },
        },
    )?;

    let error = manager
        .create_workspace(WorkspaceData { archive })
        .await
        .unwrap_err();

    assert!(error.to_string().contains("UNIQUE constraint failed"));
    assert!(killed.load(Ordering::SeqCst));
    assert!(manager.metadata("1").await.is_err());
    assert!(root.path().join("work/1/workspace.tar.gz").is_file());
    assert!(root.path().join("work/1/runtime").is_dir());

    Ok(())
}

#[tokio::test]
async fn manager_routes_independent_scripted_workspaces() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("input.tar.gz");
    // The fake verifies bytes; it does not run tar or emulate a filesystem.
    std::fs::write(&archive, b"archive fixture")?;
    let steps = vec![
        exec("command -v git", "/usr/bin/git\n"),
        exec(
            "doas -n mkdir -p /workspace /workspace-input && doas -n chown \"$(id -u):$(id -g)\" /workspace /workspace-input",
            "",
        ),
        Step {
            request: Request::Upload {
                destination: "/workspace-input/workspace.tar.gz".into(),
                content: b"archive fixture".to_vec(),
            },
            result: Response::Uploaded,
        },
        exec(
            "tar -xzf /workspace-input/workspace.tar.gz -C /workspace",
            "",
        ),
        exec("cd '/workspace' && sh -c 'hello'", "hello from VM"),
        Step {
            request: Request::Exec {
                command: "cd '/workspace' && sh -c 'hello'".into(),
                stdin: vec![],
                timeout: None,
            },
            result: Response::Output {
                stdout: String::new(),
                stderr: "command failed".into(),
                exit_code: 7,
            },
        },
        Step {
            request: Request::Exec {
                command: "cd '/workspace' && sh -c 'hello'".into(),
                stdin: vec![],
                timeout: None,
            },
            result: Response::Error {
                message: "transport failed".into(),
            },
        },
        exec(
            "LC_ALL=C git -C /workspace rev-parse --show-toplevel",
            "/workspace\n",
        ),
    ];
    let database = haas::database::Database::new(std::sync::Arc::new(
        haas::database::SqliteStore::open(":memory:").await?,
    ));
    let manager = LocalWorkspaceManager::<ScriptedVm>::new(
        database.clone(),
        root.path().join("work"),
        WorkspaceConfig {
            vm: scenario(steps),
        },
    )?;
    let first = manager
        .create_workspace(WorkspaceData {
            archive: archive.clone(),
        })
        .await?;
    let second = manager.create_workspace(WorkspaceData { archive }).await?;
    assert_ne!(first.id, second.id);
    let first_thread = invocations::thread(&database, &first.id).await?;
    let second_thread = invocations::thread(&database, &second.id).await?;
    let tool = || {
        WorkspaceOperation::Shell(Shell {
            command: "hello".into(),
            options: Default::default(),
        })
    };
    assert_eq!(
        manager
            .execute(
                &first.id,
                invocations::request(&first_thread, tool()).await?
            )
            .await?
            .output,
        "hello from VM"
    );
    let nonzero = manager
        .execute(
            &first.id,
            invocations::request(&first_thread, tool()).await?,
        )
        .await?;
    assert_eq!(nonzero.exit_code, Some(7));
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
        "hello from VM"
    );
    let calls = database
        .workspace(&first.id)
        .await?
        .unwrap()
        .tool_calls(0, 10)
        .await?;
    assert_eq!(calls.len(), 3);
    assert_eq!(
        (calls[0].number, calls[1].number, calls[2].number),
        (1, 2, 3)
    );
    assert!(calls[0].committed);
    assert!(calls[1].committed);
    assert!(!calls[2].committed);
    assert_eq!(calls[0].call, tool());
    assert_eq!(calls[0].analysis, analyze(&tool()));
    assert_eq!(
        database
            .workspace(&second.id)
            .await?
            .unwrap()
            .tool_calls(0, 10)
            .await?[0]
            .number,
        1
    );

    let metadata = manager.metadata(&first.id).await?;
    assert_eq!(metadata.platform, "scripted-linux");
    assert!(metadata.is_git_repo);
    let directory = root.path().join("work").join(&first.id);
    assert!(directory.join("runtime").is_dir());
    manager.close_workspace(&first.id).await?;
    manager.close_workspace(&first.id).await?;
    assert!(manager.metadata(&first.id).await.is_err());
    assert_eq!(
        database
            .workspace(&first.id)
            .await?
            .unwrap()
            .tool_calls(0, 10)
            .await?
            .len(),
        3
    );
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
}

#[tokio::test]
async fn checkpoints_preserve_cursors_and_offline_files() -> Result<()> {
    let root = tempfile::tempdir()?;
    let checkpoint = root.path().join("saved");
    let mut fixture = scenario(vec![exec("first", "1"), exec("second", "2")]);
    fixture
        .files
        .insert("/workspace/data".into(), vec![0, 255, 10]);
    let vm = ScriptedVm::new(fixture)?;
    vm.exec("first").await?;
    vm.persist(&checkpoint).await?;
    assert!(vm.persist(&checkpoint).await.is_err());
    vm.exec("second").await?;
    vm.assert_finished().await?;

    let disk = ScriptedVm::open_offline_disk(&checkpoint).await?;
    assert_eq!(
        disk.read_file(Path::new("/workspace/data")).await?,
        [0, 255, 10]
    );
    assert!(disk.read_file(Path::new("/missing")).await.is_err());
    assert!(disk.read_file(Path::new("relative")).await.is_err());

    let restored = ScriptedVm::restore(&checkpoint, &root.path().join("restored")).await?;
    assert!(restored.exec("first").await.is_err());
    let hibernated = root.path().join("hibernated");
    restored.hibernate(&hibernated).await?;
    let resumed = ScriptedVm::restore(&hibernated, &root.path().join("resumed")).await?;
    assert_eq!(resumed.exec("second").await?.stdout, "2");
    resumed.assert_finished().await?;
    assert!(
        ScriptedVm::restore(&checkpoint, &root.path().join("resumed"))
            .await
            .is_err()
    );

    // A fresh restore still starts at the saved cursor, not the last consumer's cursor.
    let independent = ScriptedVm::restore(&checkpoint, &root.path().join("independent")).await?;
    assert_eq!(independent.exec("second").await?.stdout, "2");

    Ok(())
}

#[tokio::test]
async fn invalid_checkpoint_cursors_are_rejected_before_creating_runtime() -> Result<()> {
    let root = tempfile::tempdir()?;
    let checkpoint = root.path().join("saved");
    let vm = ScriptedVm::new(scenario(vec![exec("one", "")]))?;
    vm.hibernate(&checkpoint).await?;
    let file = checkpoint.join("scripted.json");
    let mut saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&file)?)?;
    saved["positions"] = serde_json::json!([2]);
    std::fs::write(&file, serde_json::to_vec(&saved)?)?;
    let runtime = root.path().join("runtime");
    assert!(ScriptedVm::restore(&checkpoint, &runtime).await.is_err());
    assert!(!runtime.exists());
    assert!(ScriptedVm::open_offline_disk(&checkpoint).await.is_err());

    Ok(())
}
