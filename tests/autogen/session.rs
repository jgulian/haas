#[path = "support/opencode.rs"]
mod opencode_support;

use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::{Path as ApiPath, State},
    http::StatusCode,
    routing::{get, post},
};
use haas::harness::{HarnessManager, HarnessType, ThreadId};
use haas::{
    database::{Database, SqliteStore, WorkspaceRecord, WorkspaceState},
    harness::{Event, TurnOutcome},
    session::SessionManager,
    workspace::WorkspaceManager,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{task::JoinHandle, time::timeout};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

struct Server {
    url: String,
    task: JoinHandle<()>,
}

impl Server {
    async fn new(router: Router) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Ok(Self { url, task })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
struct Workspaces {
    database: Database,
    fail_cleanup: bool,
    stopped: Arc<Mutex<Vec<String>>>,
    hints: Arc<Mutex<Vec<(String, haas::workspace::WorkspaceHint)>>>,
}

#[async_trait]
impl WorkspaceManager for Workspaces {
    type Data = String;

    async fn create_workspace(&self, id: String) -> Result<WorkspaceRecord> {
        let record = WorkspaceRecord {
            id,
            state: WorkspaceState::Live,
        };
        self.database.create_workspace(record.clone()).await?;
        Ok(record)
    }

    async fn hint(&self, id: &str, hint: haas::workspace::WorkspaceHint) -> Result<()> {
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

#[derive(Clone)]
struct Fake {
    callback_url: Arc<Mutex<Option<String>>>,
    next: Arc<AtomicUsize>,
    live: Arc<Mutex<HashSet<String>>>,
    metadata: Arc<Mutex<HashMap<String, Value>>>,
    messages: Arc<Mutex<Vec<(String, Value)>>>,
}

impl Fake {
    fn new() -> Self {
        Self {
            callback_url: Default::default(),
            next: Arc::new(AtomicUsize::new(1)),
            live: Default::default(),
            metadata: Default::default(),
            messages: Default::default(),
        }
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

    fn forward_to(&self, base: &str) {
        *self.callback_url.lock().unwrap() = Some(base.to_owned());
    }

    fn router(&self) -> Router {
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

async fn create(State(fake): State<Fake>, Json(body): Json<Value>) -> Json<Value> {
    let id = format!("native-{}", fake.next.fetch_add(1, Ordering::SeqCst));
    fake.live.lock().unwrap().insert(id.clone());
    fake.metadata
        .lock()
        .unwrap()
        .insert(id.clone(), body["metadata"].clone());
    Json(json!({"id": id}))
}

async fn lookup(
    State(fake): State<Fake>,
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
    State(fake): State<Fake>,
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
    State(fake): State<Fake>,
    ApiPath(id): ApiPath<String>,
) -> Result<StatusCode, StatusCode> {
    fake.live.lock().unwrap().remove(&id);
    fake.event("session.deleted", json!({"info": {"id": id}}))
        .await
        .unwrap();
    Ok(StatusCode::NO_CONTENT)
}

async fn send(
    State(fake): State<Fake>,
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
    manager: &SessionManager<Workspaces>,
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

#[cfg(unix)]
#[tokio::test]
async fn concurrent_sessions_persist_typed_events_and_replay_after_stop() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let fake = Fake::new();
    let server = Server::new(fake.router()).await?;

    let database = Database::new(Arc::new(
        SqliteStore::open(directory.path().join("db")).await?,
    ));
    let workspaces = Workspaces {
        database: database.clone(),
        fail_cleanup: false,
        stopped: Default::default(),
        hints: Default::default(),
    };
    let (harness, _plugin_server, callback_url) = opencode_support::start(
        fake_binary(directory.path(), &server.url)?,
        directory.path(),
        Path::new(env!("CARGO_MANIFEST_DIR")).join("third_party/opencode/plugin.ts"),
        database.clone(),
        Arc::new(workspaces.clone()),
    )
    .await?;
    fake.forward_to(&callback_url);
    let manager = SessionManager::new(
        database.clone(),
        HashMap::from([(
            HarnessType::OpenCode,
            Box::new(harness) as Box<dyn haas::harness::HarnessManager>,
        )]),
        workspaces.clone(),
    );
    let created_a = manager
        .start_session(HarnessType::OpenCode, "a".into())
        .await?;
    let b = manager
        .start_session(HarnessType::OpenCode, "b".into())
        .await?
        .session_id;
    let at = database
        .thread(&created_a.initial_thread_id)
        .await?
        .expect("initial thread returned by session creation");
    assert_eq!(at.record().await?.unwrap().session_id, created_a.session_id);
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
                model: Some("provider/child".into()),
            },
        )
        .await?;
    let child = database.thread(&child_id).await?.unwrap();
    let child_record = child.record().await?.unwrap();
    assert_eq!(child_record.session_id, a);
    assert_eq!(child_record.parent_thread_id.as_deref(), Some(at.id()));
    assert_eq!(
        database.session(&a).await?.unwrap().threads().await?.len(),
        2
    );
    assert_eq!(
        database
            .session(&a)
            .await?
            .unwrap()
            .workspace()
            .await?
            .unwrap()
            .id(),
        "a"
    );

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
        turn(&manager, at.id(), "alpha"),
        turn(&manager, bt.id(), "beta"),
        turn(&manager, child.id(), "child"),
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
            .filter(|(_, hint)| *hint == haas::workspace::WorkspaceHint::TurnStarted)
            .count(),
        3
    );
    assert_eq!(
        hints
            .iter()
            .filter(|(_, hint)| *hint == haas::workspace::WorkspaceHint::TurnFinished)
            .count(),
        3
    );
    // Sending again reuses the creation-time settings without supplying options.
    manager.send(child.id(), "another child message").await?;
    let native_child = child.record().await?.unwrap().harness_thread_id;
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
    assert!(
        database
            .session(&a)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .closed
    );
    assert!(
        manager
            .create_child_thread(at.id(), Default::default())
            .await
            .is_err()
    );
    assert!(
        !database
            .session(&b)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .closed
    );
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
    let directory = tempfile::tempdir()?;
    let fake = Fake::new();
    let server = Server::new(fake.router()).await?;

    let path = directory.path().join("db");
    let database = Database::new(Arc::new(SqliteStore::open(&path).await?));
    let connection = rusqlite::Connection::open(path)?;
    connection.execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON sessions BEGIN SELECT RAISE(ABORT,'fail'); END;",
    )?;
    let workspaces = Workspaces {
        database: database.clone(),
        fail_cleanup: false,
        stopped: Default::default(),
        hints: Default::default(),
    };
    let (harness, _plugin_server, callback_url) = opencode_support::start(
        fake_binary(directory.path(), &server.url)?,
        directory.path(),
        Path::new(env!("CARGO_MANIFEST_DIR")).join("third_party/opencode/plugin.ts"),
        database.clone(),
        Arc::new(workspaces.clone()),
    )
    .await?;
    fake.forward_to(&callback_url);
    let manager = SessionManager::new(
        database.clone(),
        HashMap::from([(
            HarnessType::OpenCode,
            Box::new(harness) as Box<dyn haas::harness::HarnessManager>,
        )]),
        workspaces.clone(),
    );
    assert!(
        manager
            .start_session(HarnessType::OpenCode, "a".into())
            .await
            .is_err()
    );
    assert!(fake.live.lock().unwrap().is_empty());
    assert_eq!(workspaces.stopped.lock().unwrap().as_slice(), ["a"]);
    assert!(database.workspace("a").await?.is_some());
    Ok(())
}

#[tokio::test]
#[ignore = "requires .haas/bin/opencode; runs a local fake LLM, no provider credentials"]
async fn real_opencode_turn_persists_events() -> Result<()> {
    async fn completion() -> impl axum::response::IntoResponse {
        let chunks = [
            json!({"id":"test","object":"chat.completion.chunk","model":"mock","choices":[{"index":0,"delta":{"role":"assistant","content":"Hello from mock"},"finish_reason":null}]}),
            json!({"id":"test","object":"chat.completion.chunk","model":"mock","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":3,"total_tokens":13}}),
        ];
        let body = chunks
            .iter()
            .map(|chunk| format!("data: {chunk}\n\n"))
            .collect::<String>()
            + "data: [DONE]\n\n";
        ([("content-type", "text/event-stream")], body)
    }
    let provider =
        Server::new(Router::new().route("/v1/chat/completions", post(completion))).await?;
    let directory = tempfile::tempdir()?;
    std::fs::write(
        directory.path().join("opencode.json"),
        serde_json::to_vec(&json!({
            "autoupdate":false,"share":"disabled","model":"mock/mock","small_model":"mock/mock",
            "provider":{"mock":{"npm":"@ai-sdk/openai-compatible","name":"mock","options":{"baseURL":format!("{}/v1",provider.url),"apiKey":"mock"},"models":{"mock":{"name":"mock","limit":{"context":32000,"output":1000}}}}}
        }))?,
    )?;

    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let workspaces = Workspaces {
        database: database.clone(),
        fail_cleanup: false,
        stopped: Default::default(),
        hints: Default::default(),
    };
    let (harness, _plugin_server, _callback_url) = opencode_support::start(
        Path::new(env!("CARGO_MANIFEST_DIR")).join(".haas/bin/opencode"),
        directory.path(),
        Path::new(env!("CARGO_MANIFEST_DIR")).join(".haas/build/plugin.js"),
        database.clone(),
        Arc::new(workspaces.clone()),
    )
    .await?;
    let manager = SessionManager::new(
        database.clone(),
        HashMap::from([(
            HarnessType::OpenCode,
            Box::new(harness) as Box<dyn haas::harness::HarnessManager>,
        )]),
        workspaces.clone(),
    );
    let session = manager
        .start_session(HarnessType::OpenCode, "workspace".into())
        .await?
        .session_id;
    let thread = database
        .session(&session)
        .await?
        .unwrap()
        .threads()
        .await?
        .remove(0);
    let events = turn(&manager, thread.id(), "Say hello").await?;
    assert!(
        events
            .iter()
            .flat_map(|batch| &batch.events)
            .any(|e| match e {
                Event::ContentUpdated {
                    update:
                        haas::harness::TextUpdate::Delta(text)
                        | haas::harness::TextUpdate::Snapshot(text),
                    ..
                } => text.contains("Hello from mock"),
                _ => false,
            })
    );
    manager.stop_session(&session).await?;
    assert!(
        database
            .session(&session)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .closed
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn failed_event_commit_is_not_forwarded_and_workspace_can_be_stopped() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let fake = Fake::new();
    let server = Server::new(fake.router()).await?;

    let path = directory.path().join("db");
    let database = Database::new(Arc::new(SqliteStore::open(&path).await?));
    let workspaces = Workspaces {
        database: database.clone(),
        fail_cleanup: false,
        stopped: Default::default(),
        hints: Default::default(),
    };
    let (harness, _plugin_server, callback_url) = opencode_support::start(
        fake_binary(directory.path(), &server.url)?,
        directory.path(),
        Path::new(env!("CARGO_MANIFEST_DIR")).join("third_party/opencode/plugin.ts"),
        database.clone(),
        Arc::new(workspaces.clone()),
    )
    .await?;
    fake.forward_to(&callback_url);
    let manager = SessionManager::new(
        database.clone(),
        HashMap::from([(
            HarnessType::OpenCode,
            Box::new(harness) as Box<dyn haas::harness::HarnessManager>,
        )]),
        workspaces.clone(),
    );
    let session = manager
        .start_session(HarnessType::OpenCode, "workspace".into())
        .await?
        .session_id;
    let thread = database
        .session(&session)
        .await?
        .unwrap()
        .threads()
        .await?
        .remove(0);
    let connection = rusqlite::Connection::open(path)?;
    connection.execute_batch("CREATE TRIGGER fail BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'failed commit'); END;")?;
    let mut listener = manager.listen(thread.id(), 0).await?;
    assert!(manager.send(thread.id(), "hello").await.is_err());
    assert!(
        timeout(Duration::from_millis(200), listener.recv())
            .await
            .is_err()
    );
    assert!(thread.events(0, 10).await?.is_empty());
    assert!(
        !database
            .session(&session)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .closed
    );
    assert!(manager.stop_session(&session).await.is_err());
    assert!(fake.live.lock().unwrap().is_empty());
    assert_eq!(workspaces.stopped.lock().unwrap().as_slice(), ["workspace"]);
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
            let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
            let workspaces = Workspaces {
                database: database.clone(),
                fail_cleanup,
                stopped: Default::default(),
                hints: Default::default(),
            };
            let manager = SessionManager::new(
                database,
                HashMap::from([(
                    HarnessType::OpenCode,
                    Box::new(harness) as Box<dyn HarnessManager>,
                )]),
                workspaces.clone(),
            );

            let error = manager
                .start_session(HarnessType::OpenCode, "workspace".into())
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
    let directory = tempfile::tempdir()?;
    let fake = Fake::new();
    let server = Server::new(fake.router()).await?;

    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let workspaces = Workspaces {
        database: database.clone(),
        fail_cleanup: false,
        stopped: Default::default(),
        hints: Default::default(),
    };
    let (harness, _plugin_server, callback_url) = opencode_support::start(
        fake_binary(directory.path(), &server.url)?,
        directory.path(),
        Path::new(env!("CARGO_MANIFEST_DIR")).join("third_party/opencode/plugin.ts"),
        database.clone(),
        Arc::new(workspaces.clone()),
    )
    .await?;
    fake.forward_to(&callback_url);
    let manager = SessionManager::new(
        database.clone(),
        HashMap::from([(
            HarnessType::OpenCode,
            Box::new(harness) as Box<dyn haas::harness::HarnessManager>,
        )]),
        workspaces.clone(),
    );
    let session = manager
        .start_session(HarnessType::OpenCode, "workspace".into())
        .await?
        .session_id;
    let thread = database
        .session(&session)
        .await?
        .unwrap()
        .threads()
        .await?
        .remove(0);
    let id = thread.record().await?.unwrap().harness_thread_id;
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
    let directory = tempfile::tempdir()?;
    let fake = Fake::new();
    let server = Server::new(fake.router()).await?;

    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let workspaces = Workspaces {
        database: database.clone(),
        fail_cleanup: false,
        stopped: Default::default(),
        hints: Default::default(),
    };
    let (harness, _plugin_server, callback_url) = opencode_support::start(
        fake_binary(directory.path(), &server.url)?,
        directory.path(),
        Path::new(env!("CARGO_MANIFEST_DIR")).join("third_party/opencode/plugin.ts"),
        database.clone(),
        Arc::new(workspaces.clone()),
    )
    .await?;
    fake.forward_to(&callback_url);
    let manager = SessionManager::new(
        database.clone(),
        HashMap::from([(
            HarnessType::OpenCode,
            Box::new(harness) as Box<dyn haas::harness::HarnessManager>,
        )]),
        workspaces.clone(),
    );
    let session = manager
        .start_session(HarnessType::OpenCode, "workspace".into())
        .await?
        .session_id;
    let thread = database
        .session(&session)
        .await?
        .unwrap()
        .threads()
        .await?
        .remove(0);
    let id = thread.record().await?.unwrap().harness_thread_id;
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
    assert!(
        !database
            .session(&session)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .closed
    );

    let unknown = json!({"type":"future.event","properties":{"sessionID":id,"opaque":[1,2,3]}});
    fake.emit_raw(unknown.clone()).await?;
    manager.stop_session(&session).await?;
    let records = thread.events(0, 10).await?;
    assert_eq!(records[1].data, unknown);
    assert_eq!(records[2].data["type"], "session.deleted");
    assert!(
        database
            .session(&session)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .closed
    );
    Ok(())
}
