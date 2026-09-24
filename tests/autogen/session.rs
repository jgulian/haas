#[path = "support/opencode.rs"]
mod opencode_support;

#[path = "support/server.rs"]
mod server;

#[path = "support/unavailable_harness.rs"]
mod unavailable_harness;

use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::{Path as ApiPath, State},
    http::StatusCode,
    routing::{get, post},
};
use haas::harness::{HarnessManager, HarnessType, Model, ThreadId, opencode_router};
use haas::{
    database::{Database, SqliteStore, Thread, WorkspaceRecord, WorkspaceState},
    harness::{Event, TurnOutcome},
    session::SessionManager,
    workspace::{WorkspaceData, WorkspaceHint, WorkspaceManager},
};
use serde_json::{Value, json};
use server::Server;
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::time::timeout;
use unavailable_harness::UnavailableHarness;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

struct Workspaces {
    database: Database,
    fail_cleanup: bool,
    stopped: Mutex<Vec<String>>,
    hints: Mutex<Vec<(String, WorkspaceHint)>>,
}

impl Workspaces {
    fn new(database: Database, fail_cleanup: bool) -> Arc<Self> {
        Arc::new(Self {
            database,
            fail_cleanup,
            stopped: Default::default(),
            hints: Default::default(),
        })
    }
}

#[async_trait]
impl WorkspaceManager for Workspaces {
    async fn create_workspace(&self, data: WorkspaceData) -> Result<WorkspaceRecord> {
        let record = WorkspaceRecord {
            id: data.archive.display().to_string(),
            state: WorkspaceState::Live,
        };
        self.database.create_workspace(record.clone()).await?;
        Ok(record)
    }

    async fn hint(&self, id: &str, hint: WorkspaceHint) -> Result<()> {
        self.hints.lock().unwrap().push((id.to_owned(), hint));
        Ok(())
    }

    async fn execute(
        &self,
        _id: &str,
        _operation: haas::workspace::WorkspaceRequest,
    ) -> Result<haas::tools::ToolOutput> {
        anyhow::bail!("Tools are outside this test")
    }

    async fn metadata(&self, _: &str) -> Result<haas::workspace::WorkspaceMetadata> {
        Ok(haas::workspace::WorkspaceMetadata {
            directory: "/workspace".into(),
            worktree: "/workspace".into(),
            is_git_repo: false,
            platform: "linux".into(),
            date: "2026-09-15".into(),
        })
    }

    async fn close_workspace(&self, id: &str) -> Result<()> {
        self.stopped.lock().unwrap().push(id.to_owned());
        anyhow::ensure!(!self.fail_cleanup, "workspace cleanup injected failure");
        Ok(())
    }
}

struct Fake {
    callback_url: Mutex<Option<String>>,
    next: AtomicUsize,
    live: Mutex<HashSet<String>>,
    metadata: Mutex<HashMap<String, Value>>,
    messages: Mutex<Vec<(String, Value)>>,
}

impl Fake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            callback_url: Default::default(),
            next: AtomicUsize::new(1),
            live: Default::default(),
            metadata: Default::default(),
            messages: Default::default(),
        })
    }

    async fn emit_raw(&self, event: Value) -> Result<()> {
        let native_id = event["properties"]["sessionID"]
            .as_str()
            .or_else(|| event["properties"]["part"]["sessionID"].as_str())
            .or_else(|| event["properties"]["info"]["sessionID"].as_str())
            .or_else(|| event["properties"]["info"]["id"].as_str())
            .context("Event has no native thread ID")?;
        let session_id = self
            .metadata
            .lock()
            .unwrap()
            .get(native_id)
            .and_then(|value| value["haas_session_id"].as_str().map(str::to_owned));
        if let Some(session_id) = session_id {
            let url = self
                .callback_url
                .lock()
                .unwrap()
                .clone()
                .context("Callback not configured")?;
            reqwest::Client::new()
                .post(format!("{url}/internal/events"))
                .json(&json!({"session_id": session_id, "thread_id": native_id, "event": event}))
                .send()
                .await?
                .error_for_status()?;
        }
        Ok(())
    }

    async fn event(&self, kind: &str, properties: Value) -> Result<()> {
        self.emit_raw(json!({"type": kind, "properties": properties}))
            .await
    }

    fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/session", post(create))
            .route("/session/{id}", get(lookup).patch(update).delete(remove))
            .route(
                "/session/{id}/abort",
                post(|| async { StatusCode::NO_CONTENT }),
            )
            .route("/session/{id}/prompt_async", post(send))
            .with_state(self.clone())
    }
}

async fn create(State(fake): State<Arc<Fake>>, Json(body): Json<Value>) -> Json<Value> {
    let id = format!("native-{}", fake.next.fetch_add(1, Ordering::SeqCst));
    fake.live.lock().unwrap().insert(id.clone());
    fake.metadata
        .lock()
        .unwrap()
        .insert(id.clone(), body["metadata"].clone());
    Json(json!({"id": id}))
}

async fn lookup(
    State(fake): State<Arc<Fake>>,
    ApiPath(id): ApiPath<String>,
) -> Result<Json<Value>, StatusCode> {
    if fake.live.lock().unwrap().contains(&id) {
        Ok(Json(
            json!({"id":id,"metadata":fake.metadata.lock().unwrap()[&id]}),
        ))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

async fn update(
    State(fake): State<Arc<Fake>>,
    ApiPath(id): ApiPath<String>,
    Json(body): Json<Value>,
) -> StatusCode {
    fake.metadata
        .lock()
        .unwrap()
        .insert(id, body["metadata"].clone());
    StatusCode::OK
}

async fn remove(
    State(fake): State<Arc<Fake>>,
    ApiPath(id): ApiPath<String>,
) -> Result<StatusCode, StatusCode> {
    fake.live.lock().unwrap().remove(&id);
    fake.event("session.deleted", json!({"info": {"id": id}}))
        .await
        .unwrap();
    Ok(StatusCode::NO_CONTENT)
}

async fn send(
    State(fake): State<Arc<Fake>>,
    ApiPath(id): ApiPath<String>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    if !fake.live.lock().unwrap().contains(&id) {
        return Err(StatusCode::NOT_FOUND);
    }
    let text = body["parts"][0]["text"].as_str().unwrap();
    fake.messages
        .lock()
        .unwrap()
        .push((id.clone(), body.clone()));
    fake.event(
        "session.status",
        json!({"sessionID":id,"status":{"type":"busy"}}),
    )
    .await
    .unwrap();
    fake.event(
        "message.updated",
        json!({"info":{"sessionID":id,"id":"message","role":"assistant","time":{}}}),
    )
    .await
    .unwrap();
    fake.event(
        "message.part.updated",
        json!({"part":{"sessionID":id,"id":"text","messageID":"message","type":"text","text":""}}),
    )
    .await
    .unwrap();
    fake.event(
        "message.part.delta",
        json!({"sessionID":id,"partID":"text","messageID":"message","field":"text","delta":text}),
    )
    .await
    .unwrap();
    for status in ["pending", "running", "completed", "error"] {
        fake.event("message.part.updated", json!({"part":{"sessionID":id,"id":"tool","messageID":"message","type":"tool","callID":"call","tool":"read","state":{"status":status,"input":{},"output":"result"}}})).await.map_err(|_| StatusCode::BAD_GATEWAY)?;
    }
    fake.event("message.part.delta", json!({"sessionID":id,"partID":"tool","messageID":"message","field":"text","delta":"tool data"})).await.map_err(|_| StatusCode::BAD_GATEWAY)?;
    fake.event("message.updated", json!({"info":{"sessionID":id,"id":"message","role":"assistant","time":{"completed":1},"finish":"stop"}})).await.map_err(|_| StatusCode::BAD_GATEWAY)?;
    fake.event(
        "session.status",
        json!({"sessionID":id,"status":{"type":"idle"}}),
    )
    .await
    .unwrap();
    fake.event("session.idle", json!({"sessionID":id}))
        .await
        .unwrap();
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(unix)]
fn fake_binary(directory: &Path, url: &str) -> Result<std::path::PathBuf> {
    let path = directory.join("fake-opencode");
    std::fs::write(
        &path,
        format!("#!/bin/sh\necho 'opencode server listening on {url}'\nexec sleep 300\n"),
    )?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
    Ok(path)
}

async fn turn(
    manager: &SessionManager<Arc<Workspaces>>,
    id: &str,
    message: &str,
) -> Result<Vec<haas::harness::EventBatch>> {
    let mut events = manager.listen(id, 0).await?;
    manager.send(id, message).await?;
    timeout(Duration::from_secs(30), async {
        let mut received = vec![];
        loop {
            let event = events.recv().await.context("Stream ended")??;
            let done = event.events.iter().any(|event| {
                matches!(
                    event,
                    Event::TurnFinished {
                        outcome: TurnOutcome::Completed,
                        ..
                    }
                )
            });
            received.push(event);
            if done {
                return Ok(received);
            }
        }
    })
    .await?
}

struct Setup {
    directory: TempDir,
    database: Database,
    fake: Arc<Fake>,
    workspaces: Arc<Workspaces>,
    manager: SessionManager<Arc<Workspaces>>,
    _servers: (Server, Server),
}

#[cfg(unix)]
async fn setup() -> Result<Setup> {
    let directory = tempfile::tempdir()?;
    let fake = Fake::new();
    let fake_server = Server::start(fake.router()).await?;

    let database = Database::new(SqliteStore::open(directory.path().join("db")).await?);
    let workspaces = Workspaces::new(database.clone(), false);
    let (harness, plugin_server) = opencode_support::start(
        fake_binary(directory.path(), &fake_server.url)?,
        directory.path(),
        Path::new(env!("CARGO_MANIFEST_DIR")).join("third_party/opencode/plugin.ts"),
        database.clone(),
        workspaces.clone(),
    )
    .await?;
    *fake.callback_url.lock().unwrap() = Some(plugin_server.url.clone());
    let manager = SessionManager::new(database.clone(), Box::new(harness), workspaces.clone());

    Ok(Setup {
        directory,
        database,
        fake,
        workspaces,
        manager,
        _servers: (fake_server, plugin_server),
    })
}

impl Setup {
    async fn start_session(&self) -> Result<(String, Thread)> {
        let created = self
            .manager
            .start_session(
                HarnessType::OpenCode,
                WorkspaceData {
                    archive: "workspace".into(),
                },
            )
            .await?;
        let thread = self
            .database
            .thread(&created.initial_thread_id)
            .await?
            .context("Initial thread missing")?;
        Ok((created.session_id, thread))
    }

    async fn closed(&self, session: &str) -> Result<bool> {
        Ok(self
            .database
            .session(session)
            .await?
            .context("Session missing")?
            .record()
            .closed)
    }
}

#[cfg(unix)]
#[tokio::test]
async fn concurrent_sessions_persist_typed_events_and_replay_after_stop() -> Result<()> {
    let setup = setup().await?;
    let Setup {
        directory,
        database,
        fake,
        workspaces,
        manager,
        ..
    } = &setup;
    let created_a = manager
        .start_session(
            HarnessType::OpenCode,
            WorkspaceData {
                archive: "a".into(),
            },
        )
        .await?;
    let b = manager
        .start_session(
            HarnessType::OpenCode,
            WorkspaceData {
                archive: "b".into(),
            },
        )
        .await?
        .session_id;
    let at = database
        .thread(&created_a.initial_thread_id)
        .await?
        .expect("initial thread returned by session creation");
    assert_eq!(at.record().session_id, created_a.session_id);
    let a = created_a.session_id;
    let bt = database
        .session(&b)
        .await?
        .unwrap()
        .threads()
        .await?
        .remove(0);
    assert!(
        manager
            .create_child_thread("missing", Default::default())
            .await
            .is_err()
    );
    let child_id = manager
        .create_child_thread(
            at.id(),
            haas::harness::ThreadOptions {
                system_prompt: Some("Child instructions".into()),
                model: Some(Model {
                    provider: "provider".into(),
                    id: "child".into(),
                }),
            },
        )
        .await?;
    let child = database.thread(&child_id).await?.unwrap();
    let child_record = child.record();
    assert_eq!(child_record.session_id, a);
    assert_eq!(child_record.parent_thread_id.as_deref(), Some(at.id()));
    assert_eq!(
        database.session(&a).await?.unwrap().threads().await?.len(),
        2
    );
    let workspace_id = database
        .session(&a)
        .await?
        .unwrap()
        .record()
        .workspace_id
        .clone();
    assert_eq!(database.workspace(&workspace_id).await?.unwrap().id(), "a");

    // Failed registration must clean up only the new native thread.
    let connection = rusqlite::Connection::open(directory.path().join("db"))?;
    connection.execute_batch("CREATE TRIGGER fail_extra_thread BEFORE INSERT ON threads BEGIN SELECT RAISE(FAIL, 'injected thread failure'); END;")?;
    assert!(
        manager
            .create_child_thread(at.id(), Default::default())
            .await
            .is_err()
    );
    connection.execute_batch("DROP TRIGGER fail_extra_thread;")?;
    assert_eq!(fake.live.lock().unwrap().len(), 3);
    assert!(workspaces.stopped.lock().unwrap().is_empty());

    let (ae, be, ce) = tokio::try_join!(
        turn(manager, at.id(), "alpha"),
        turn(manager, bt.id(), "beta"),
        turn(manager, child.id(), "child"),
    )?;
    for (events, expected, thread) in [
        (&ae, "alpha", &at),
        (&be, "beta", &bt),
        (&ce, "child", &child),
    ] {
        assert_eq!(
            events.iter().map(|batch| batch.events.len()).sum::<usize>(),
            6
        );
        for (index, event) in events.iter().enumerate() {
            assert_eq!(event.cursor, index as u64 + 1);
        }
        assert!(events.iter().flat_map(|batch| &batch.events).any(|e| matches!(e, Event::ContentUpdated { update: haas::harness::TextUpdate::Delta(text), .. } if text == expected)));
        let stored = thread.events(0, 100).await?;
        assert!(stored.len() >= events.len());
        assert_eq!(stored[0].data["type"], "session.status");
        assert_eq!(
            stored
                .iter()
                .filter(|raw| raw.data["properties"]["part"]["type"] == "tool")
                .count(),
            4
        );
        assert!(events.iter().any(|batch| batch.events.is_empty()));
    }
    timeout(Duration::from_secs(5), async {
        loop {
            if workspaces.hints.lock().unwrap().len() >= 6 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let hints = workspaces.hints.lock().unwrap().clone();
    assert_eq!(
        hints
            .iter()
            .filter(|(_, hint)| *hint == WorkspaceHint::TurnStarted)
            .count(),
        3
    );
    assert_eq!(
        hints
            .iter()
            .filter(|(_, hint)| *hint == WorkspaceHint::TurnFinished)
            .count(),
        3
    );
    // Sending again reuses the creation-time settings without supplying options.
    manager.send(child.id(), "another child message").await?;
    let native_child = child.record().harness_thread_id.clone();
    {
        let messages = fake.messages.lock().unwrap();
        let child_messages: Vec<_> = messages
            .iter()
            .filter(|(id, _)| id == &native_child)
            .collect();
        assert_eq!(child_messages.len(), 2);
        for (_, body) in child_messages {
            assert_eq!(body["system"], "Child instructions");
            assert_eq!(
                body["model"],
                json!({"providerID":"provider", "modelID":"child"})
            );
        }
        for (_, body) in messages.iter().filter(|(id, _)| id != &native_child) {
            assert!(body.get("system").is_none());
            assert!(body.get("model").is_none());
        }
    }
    assert_eq!(
        fake.metadata.lock().unwrap()[&native_child]["haas_session_id"],
        a
    );

    manager.stop_session(&a).await?;
    assert!(setup.closed(&a).await?);
    assert!(
        manager
            .create_child_thread(at.id(), Default::default())
            .await
            .is_err()
    );
    assert!(!setup.closed(&b).await?);
    assert!(manager.send(at.id(), "no").await.is_err());
    let mut replay = manager.listen(at.id(), 4).await?;
    let mut cursors = vec![];
    timeout(Duration::from_secs(5), async {
        while let Some(event) = replay.recv().await {
            cursors.push(event?.cursor);
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert_eq!(cursors, (5..=13).collect::<Vec<_>>());
    manager.stop_session(&b).await?;
    assert!(fake.live.lock().unwrap().is_empty());
    assert_eq!(workspaces.stopped.lock().unwrap().as_slice(), ["a", "b"]);
    assert!(database.session(&a).await?.is_some());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn persistence_failure_cleans_up_allocations() -> Result<()> {
    let setup = setup().await?;
    let connection = rusqlite::Connection::open(setup.directory.path().join("db"))?;
    connection.execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON sessions BEGIN SELECT RAISE(ABORT,'fail'); END;",
    )?;
    assert!(
        setup
            .manager
            .start_session(
                HarnessType::OpenCode,
                WorkspaceData {
                    archive: "a".into()
                }
            )
            .await
            .is_err()
    );
    assert!(setup.fake.live.lock().unwrap().is_empty());
    assert_eq!(setup.workspaces.stopped.lock().unwrap().as_slice(), ["a"]);
    assert!(setup.database.workspace("a").await?.is_some());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn failed_event_commit_is_not_forwarded_and_workspace_can_be_stopped() -> Result<()> {
    let setup = setup().await?;
    let (session, thread) = setup.start_session().await?;
    let manager = &setup.manager;
    let connection = rusqlite::Connection::open(setup.directory.path().join("db"))?;
    connection.execute_batch("CREATE TRIGGER fail BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'failed commit'); END;")?;
    let mut listener = manager.listen(thread.id(), 0).await?;
    assert!(manager.send(thread.id(), "hello").await.is_err());
    assert!(
        timeout(Duration::from_millis(200), listener.recv())
            .await
            .is_err()
    );
    assert!(thread.events(0, 10).await?.is_empty());
    assert!(!setup.closed(&session).await?);
    assert!(manager.stop_session(&session).await.is_err());
    assert!(setup.fake.live.lock().unwrap().is_empty());
    assert_eq!(
        setup.workspaces.stopped.lock().unwrap().as_slice(),
        ["workspace"]
    );
    connection.execute_batch("DROP TRIGGER fail")?;
    manager.stop_session(&session).await?;
    Ok(())
}

#[tokio::test]
async fn setup_errors_preserve_the_cause_and_report_all_cleanup_failures() -> Result<()> {
    struct FailingHarness {
        fail_start: bool,
        fail_cleanup: bool,
        stopped: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl HarnessManager for FailingHarness {
        fn decoder(&self, _: &str) -> Box<dyn haas::harness::EventDecoder> {
            unreachable!()
        }

        async fn start_thread(&self, _: haas::harness::ThreadOptions) -> Result<ThreadId> {
            if self.fail_start {
                return Err(std::io::Error::other("injected setup failure").into());
            }
            Ok("native".into())
        }

        async fn bind_session(&self, _: &str, _: &str) -> Result<()> {
            Err(std::io::Error::other("injected setup failure").into())
        }

        async fn stop_thread(&self, id: &str) -> Result<()> {
            assert_eq!(id, "native");
            self.stopped.fetch_add(1, Ordering::SeqCst);
            anyhow::ensure!(!self.fail_cleanup, "thread cleanup injected failure");
            Ok(())
        }

        async fn send(&self, _: &str, _: &str) -> Result<()> {
            unreachable!()
        }
    }

    for fail_start in [true, false] {
        for fail_cleanup in [true, false] {
            let stopped = Arc::new(AtomicUsize::new(0));
            let harness = FailingHarness {
                fail_start,
                fail_cleanup,
                stopped: stopped.clone(),
            };
            let directory = tempfile::tempdir()?;
            let database =
                Database::new(SqliteStore::open(directory.path().join("haas.sqlite")).await?);
            let workspaces = Workspaces::new(database.clone(), fail_cleanup);
            let manager = SessionManager::new(database, Box::new(harness), workspaces.clone());

            let error = manager
                .start_session(
                    HarnessType::OpenCode,
                    WorkspaceData {
                        archive: "workspace".into(),
                    },
                )
                .await
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<std::io::Error>().unwrap().to_string(),
                "injected setup failure"
            );
            assert_eq!(stopped.load(Ordering::SeqCst), usize::from(!fail_start));
            assert_eq!(workspaces.stopped.lock().unwrap().as_slice(), ["workspace"]);
            let report = format!("{error:#}");
            assert!(report.contains("injected setup failure"));
            assert_eq!(
                report.contains("workspace cleanup injected failure"),
                fail_cleanup
            );
            assert_eq!(
                report.contains("thread cleanup injected failure"),
                fail_cleanup && !fail_start
            );
        }
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn raw_event_batches_resume_with_decoder_state() -> Result<()> {
    let setup = setup().await?;
    let (session, thread) = setup.start_session().await?;
    let (manager, fake) = (&setup.manager, &setup.fake);
    let id = thread.record().harness_thread_id.clone();
    let mut listener = manager.listen(thread.id(), 0).await?;
    fake.event(
        "message.updated",
        json!({"info":{"sessionID":id,"id":"m","role":"assistant","time":{"completed":1}}}),
    )
    .await
    .unwrap();
    let batch = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()?;
    assert_eq!(batch.cursor, 1);
    assert!(matches!(
        batch.events.as_slice(),
        [Event::MessageStarted { .. }, Event::MessageFinished { .. }]
    ));
    drop(listener);

    fake.event("message.part.updated", json!({"part":{"sessionID":id,"messageID":"m","id":"p","type":"reasoning","text":"before"}})).await.unwrap();
    fake.event(
        "message.part.delta",
        json!({"sessionID":id,"messageID":"m","partID":"p","field":"text","delta":" after"}),
    )
    .await
    .unwrap();
    // The prefix includes the part's kind, needed to decode cursor 3 correctly.
    let mut resumed = manager.listen(thread.id(), 2).await?;
    let batch = timeout(Duration::from_secs(5), resumed.recv())
        .await?
        .unwrap()?;
    assert_eq!(batch.cursor, 3);
    assert!(
        matches!(batch.events.as_slice(), [Event::ContentUpdated { kind: haas::harness::ContentKind::Reasoning, update: haas::harness::TextUpdate::Delta(text), .. }] if text == " after")
    );
    manager.stop_session(&session).await?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn conversion_failure_preserves_raw_data_and_does_not_stop_ingestion() -> Result<()> {
    let setup = setup().await?;
    let (session, thread) = setup.start_session().await?;
    let (manager, fake) = (&setup.manager, &setup.fake);
    let id = thread.record().harness_thread_id.clone();
    let mut listener = manager.listen(thread.id(), 0).await?;
    let raw = json!({"id":"native-event","type":"message.updated","extra":{"preserve":true},"properties":{"info":{"sessionID":id,"id":"m","role":"future-role"}}});
    fake.emit_raw(raw.clone()).await?;
    let error = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()
        .err()
        .context("Expected conversion error")?;
    assert!(format!("{error:#}").contains("cursor 1"));
    assert_eq!(thread.events(0, 10).await?[0].data, raw);
    assert!(!setup.closed(&session).await?);

    let unknown = json!({"type":"future.event","properties":{"sessionID":id,"opaque":[1,2,3]}});
    fake.emit_raw(unknown.clone()).await?;
    manager.stop_session(&session).await?;
    let records = thread.events(0, 10).await?;
    assert_eq!(records[1].data, unknown);
    assert_eq!(records[2].data["type"], "session.deleted");
    assert!(setup.closed(&session).await?);
    Ok(())
}

/// OpenCode's own `halt` path (packages/opencode/src/session/processor.ts) always publishes
/// `session.error` and then, via `status.set(sessionID, {type: "idle"})`
/// (packages/opencode/src/session/status.ts), both `session.status: idle` and `session.idle`
/// for the same turn. The error must end the turn immediately (so a waiting subagent caller
/// sees the failure), and the guaranteed trailing idle must not send a second hint.
#[cfg(unix)]
#[tokio::test]
async fn session_error_ends_the_turn_with_a_single_hint() -> Result<()> {
    let setup = setup().await?;
    let (session, thread) = setup.start_session().await?;
    let id = thread.record().harness_thread_id.clone();
    let mut listener = setup.manager.listen(thread.id(), 0).await?;

    setup
        .fake
        .event(
            "session.error",
            json!({"sessionID": id, "error": {"name": "ProviderError", "message": "boom"}}),
        )
        .await?;
    setup
        .fake
        .event(
            "session.status",
            json!({"sessionID": id, "status": {"type": "idle"}}),
        )
        .await?;
    setup
        .fake
        .event("session.idle", json!({"sessionID": id}))
        .await?;

    let finished = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()?;
    assert!(matches!(
        finished.events.as_slice(),
        [Event::TurnFinished {
            outcome: TurnOutcome::Failed { .. },
            ..
        }]
    ));
    // The trailing `session.status: idle` and `session.idle` decode to no display events each;
    // neither must send another hint.
    for _ in 0..2 {
        let redundant = timeout(Duration::from_secs(5), listener.recv())
            .await?
            .unwrap()?;
        assert!(redundant.events.is_empty());
    }

    let hints = setup.workspaces.hints.lock().unwrap().clone();
    assert_eq!(
        hints
            .iter()
            .filter(|(_, hint)| *hint == WorkspaceHint::TurnFinished)
            .count(),
        1
    );

    setup.manager.stop_session(&session).await?;
    Ok(())
}

/// OpenCode reports idle both through `session.status` and through a separate `session.idle`
/// event for the same turn. The workspace hint must fire once, not twice.
#[cfg(unix)]
#[tokio::test]
async fn status_idle_then_session_idle_sends_a_single_hint() -> Result<()> {
    let setup = setup().await?;
    let (session, thread) = setup.start_session().await?;
    let id = thread.record().harness_thread_id.clone();
    let mut listener = setup.manager.listen(thread.id(), 0).await?;

    setup
        .fake
        .event(
            "session.status",
            json!({"sessionID": id, "status": {"type": "busy"}}),
        )
        .await?;
    setup
        .fake
        .event(
            "session.status",
            json!({"sessionID": id, "status": {"type": "idle"}}),
        )
        .await?;
    setup
        .fake
        .event("session.idle", json!({"sessionID": id}))
        .await?;

    let started = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()?;
    assert!(matches!(started.events.as_slice(), [Event::TurnStarted]));
    let finished = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()?;
    assert!(matches!(
        finished.events.as_slice(),
        [Event::TurnFinished {
            outcome: TurnOutcome::Completed,
            ..
        }]
    ));
    // The trailing `session.idle` decodes to no display events; it must not send another hint.
    let redundant = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()?;
    assert!(redundant.events.is_empty());

    let hints = setup.workspaces.hints.lock().unwrap().clone();
    assert_eq!(
        hints
            .iter()
            .filter(|(_, hint)| *hint == WorkspaceHint::TurnFinished)
            .count(),
        1
    );

    setup.manager.stop_session(&session).await?;
    Ok(())
}

/// A restarted coordinator process has no memory of the turn going busy, so ending it must
/// come from the thread's persisted event log rather than a decoder cached in the old process.
#[cfg(unix)]
#[tokio::test]
async fn restart_mid_turn_still_sends_a_single_hint() -> Result<()> {
    let setup = setup().await?;
    let (session, thread) = setup.start_session().await?;
    let id = thread.record().harness_thread_id.clone();
    let mut listener = setup.manager.listen(thread.id(), 0).await?;

    setup
        .fake
        .event(
            "session.status",
            json!({"sessionID": id, "status": {"type": "busy"}}),
        )
        .await?;

    let started = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()?;
    assert!(matches!(started.events.as_slice(), [Event::TurnStarted]));

    // Simulate a coordinator restart: point the harness's event callback at a brand-new router
    // with its own empty AppState, as a freshly booted process would serve.
    let sessions = Arc::new(SessionManager::new(
        setup.database.clone(),
        Box::new(UnavailableHarness),
        setup.workspaces.clone(),
    ));
    let restarted = Server::start(opencode_router(
        setup.database.clone(),
        setup.workspaces.clone(),
        sessions,
    ))
    .await?;
    *setup.fake.callback_url.lock().unwrap() = Some(restarted.url.clone());

    setup
        .fake
        .event(
            "session.status",
            json!({"sessionID": id, "status": {"type": "idle"}}),
        )
        .await?;
    setup
        .fake
        .event("session.idle", json!({"sessionID": id}))
        .await?;

    let finished = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()?;
    assert!(matches!(
        finished.events.as_slice(),
        [Event::TurnFinished {
            outcome: TurnOutcome::Completed,
            ..
        }]
    ));
    // The trailing `session.idle` decodes to no display events; it must not send another hint.
    let redundant = timeout(Duration::from_secs(5), listener.recv())
        .await?
        .unwrap()?;
    assert!(redundant.events.is_empty());

    let hints = setup.workspaces.hints.lock().unwrap().clone();
    assert_eq!(
        hints
            .iter()
            .filter(|(_, hint)| *hint == WorkspaceHint::TurnFinished)
            .count(),
        1
    );

    setup.manager.stop_session(&session).await?;
    Ok(())
}
