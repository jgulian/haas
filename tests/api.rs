#[path = "support/server.rs"]
mod server;

#[path = "support/sse.rs"]
mod sse;

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use futures_util::StreamExt;
use haas::{
    database::{Database, NewEvent, SqliteStore, WorkspaceRecord, WorkspaceState},
    harness::{Event, EventBatch, HarnessManager, HarnessType, Role, ThreadOptions, TurnOutcome},
    session::{ClientTool, Consistency, SessionCreated, SessionManager, router as session_router},
    tools::ToolOutput,
    workspace::{WorkspaceData, WorkspaceManager},
};
use reqwest::multipart::{Form, Part};
use serde_json::{Value, json};
use server::Server;
use tempfile::TempDir;
use tokio::sync::Barrier;

/// The system prompt and model each started thread received.
type StartedThreads = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;

struct Harness {
    started: StartedThreads,
    next: AtomicUsize,
    next_message: AtomicUsize,
    sessions: Mutex<HashMap<String, String>>,
    database: Database,
}

#[async_trait]
impl HarnessManager for Harness {
    async fn start_thread(&self, options: ThreadOptions) -> Result<String> {
        self.started.lock().unwrap().push((
            options.system_prompt,
            options.model.map(|model| model.to_string()),
        ));
        Ok(self.next.fetch_add(1, Ordering::SeqCst).to_string())
    }

    async fn stop_thread(&self, id: &str) -> Result<()> {
        self.sessions.lock().unwrap().remove(id);
        Ok(())
    }

    /// Echoes the message as the harness would and completes the turn at once.
    async fn send(&self, id: &str, message: &str) -> Result<()> {
        anyhow::ensure!(message != "bad", "Injected delivery failure");
        let message_id = format!("msg_{}", self.next_message.fetch_add(1, Ordering::SeqCst));
        let session_id = self.sessions.lock().unwrap()[id].clone();
        let session = self.database.session(&session_id).await?.unwrap();
        for thread in session.threads().await? {
            if thread.record().harness_thread_id == id {
                thread
                    .append_events(vec![
                        NewEvent {
                            event: Some(Event::TurnStarted),
                            native: None,
                        },
                        NewEvent {
                            event: Some(Event::MessageStarted {
                                message_id: message_id.clone(),
                                role: Role::User,
                            }),
                            native: Some(json!({"message": message})),
                        },
                        NewEvent {
                            event: Some(Event::TurnFinished {
                                outcome: TurnOutcome::Completed,
                            }),
                            native: None,
                        },
                    ])
                    .await?;
                return Ok(());
            }
        }
        anyhow::bail!("Thread not found")
    }

    async fn bind_session(&self, id: &str, session_id: &str) -> Result<()> {
        self.sessions
            .lock()
            .unwrap()
            .insert(id.into(), session_id.into());
        Ok(())
    }
}

struct Workspaces {
    database: Database,
    next: AtomicUsize,
    create_barrier: Option<Barrier>,
}

#[async_trait]
impl WorkspaceManager for Workspaces {
    async fn create_workspace(&self, data: WorkspaceData) -> Result<WorkspaceRecord> {
        assert_eq!(tokio::fs::read(data.archive).await?, b"archive");
        if let Some(barrier) = &self.create_barrier {
            barrier.wait().await;
        }

        let record = WorkspaceRecord {
            id: self.next.fetch_add(1, Ordering::SeqCst).to_string(),
            state: WorkspaceState::Live,
        };
        self.database.create_workspace(record.clone()).await?;
        Ok(record)
    }

    async fn hint(&self, _: &str, _: haas::workspace::WorkspaceHint) -> Result<()> {
        Ok(())
    }

    async fn execute(&self, _: &str, _: haas::workspace::WorkspaceRequest) -> Result<ToolOutput> {
        anyhow::bail!("No tools in this API fixture")
    }

    async fn metadata(&self, _: &str) -> Result<haas::workspace::WorkspaceMetadata> {
        anyhow::bail!("No metadata in this API fixture")
    }

    async fn close_workspace(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

struct Fixture {
    server: Server,
    database: Database,
    started: StartedThreads,
    _directory: TempDir,
}

async fn start(create_barrier: Option<Barrier>) -> Result<Fixture> {
    let directory = tempfile::tempdir()?;
    let database = Database::new(SqliteStore::open(directory.path().join("haas.sqlite")).await?);
    let workspaces = Workspaces {
        database: database.clone(),
        next: AtomicUsize::new(0),
        create_barrier,
    };
    let started = StartedThreads::default();
    let manager = Arc::new(SessionManager::new(
        database.clone(),
        Box::new(Harness {
            started: started.clone(),
            next: AtomicUsize::new(0),
            next_message: AtomicUsize::new(1),
            sessions: Mutex::new(HashMap::new()),
            database: database.clone(),
        }),
        workspaces,
    ));
    let server = Server::start(session_router(manager, 1024)).await?;
    Ok(Fixture {
        server,
        database,
        started,
        _directory: directory,
    })
}

fn session_form(config: &str, archive: &'static [u8]) -> Result<Form> {
    Ok(Form::new().text("config", config.to_owned()).part(
        "archive",
        Part::bytes(archive).mime_str("application/gzip")?,
    ))
}

async fn create_status(server: &Server, form: Form) -> Result<u16> {
    Ok(reqwest::Client::new()
        .post(format!("{}/sessions", server.url))
        .multipart(form)
        .send()
        .await?
        .status()
        .as_u16())
}

async fn create_session(server: &Server, client: &reqwest::Client) -> Result<SessionCreated> {
    let response = client
        .post(format!("{}/sessions", server.url))
        .multipart(session_form("{}", b"archive")?)
        .send()
        .await?;
    assert_eq!(response.status(), 201);
    Ok(response.json().await?)
}

#[tokio::test]
async fn session_config_is_stored_and_applied_to_the_first_thread() -> Result<()> {
    let fixture = start(None).await?;
    let config = json!({
        "harness": "opencode",
        "consistency": "interactive",
        "model": "provider/model",
        "system_prompt": "Be brief.",
        "tools": [
            {"name": "lookup", "description": "Find a record.", "parameters": "{\"type\":\"object\"}"},
            {"name": "notify", "description": "", "parameters": "{}"},
        ],
    });
    let response = reqwest::Client::new()
        .post(format!("{}/sessions", fixture.server.url))
        .multipart(session_form(&config.to_string(), b"archive")?)
        .send()
        .await?;
    assert_eq!(response.status(), 201);
    let created: SessionCreated = response.json().await?;

    let session = fixture
        .database
        .session(&created.session_id)
        .await?
        .unwrap();
    assert_eq!(session.record().consistency, Consistency::Interactive);
    assert_eq!(
        session.record().tools,
        vec![
            ClientTool {
                name: "lookup".into(),
                description: "Find a record.".into(),
                parameters: r#"{"type":"object"}"#.into(),
            },
            ClientTool {
                name: "notify".into(),
                description: String::new(),
                parameters: "{}".into(),
            },
        ]
    );
    let thread = fixture.database.thread(&created.thread_id).await?.unwrap();
    assert_eq!(thread.record().harness_type, HarnessType::OpenCode);
    assert_eq!(
        fixture.started.lock().unwrap().as_slice(),
        [(Some("Be brief.".into()), Some("provider/model".into()))]
    );
    Ok(())
}

#[tokio::test]
async fn empty_session_config_uses_defaults() -> Result<()> {
    let fixture = start(None).await?;
    let created = create_session(&fixture.server, &reqwest::Client::new()).await?;

    let session = fixture
        .database
        .session(&created.session_id)
        .await?
        .unwrap();
    assert_eq!(session.record().consistency, Consistency::Interactive);
    assert!(session.record().tools.is_empty());
    assert_eq!(fixture.started.lock().unwrap().as_slice(), [(None, None)]);
    Ok(())
}

#[tokio::test]
async fn invalid_session_configs_are_rejected_before_creation() -> Result<()> {
    let fixture = start(None).await?;
    let tool = |name: &str| json!({"name": name, "description": "", "parameters": "{}"});
    let cases: [(Value, u16); 10] = [
        (json!({"unknown": true}), 400),
        (json!({"harness": "unknown"}), 400),
        (json!({"consistency": "tool"}), 400),
        (json!({"consistency": "full"}), 501),
        (json!({"model": "no-provider"}), 400),
        (
            json!({"tools": [{"name": "lookup", "description": ""}]}),
            400,
        ),
        (json!({"tools": [tool("lookup"), tool("lookup")]}), 400),
        (json!({"tools": [tool(" ")]}), 400),
        (
            json!({"tools": [{"name": "lookup", "description": "", "parameters": "[]"}]}),
            400,
        ),
        (
            json!({"tools": [{"name": "lookup", "description": "", "parameters": "{"}]}),
            400,
        ),
    ];
    for (config, status) in cases {
        assert_eq!(
            create_status(
                &fixture.server,
                session_form(&config.to_string(), b"archive")?
            )
            .await?,
            status,
            "{config}"
        );
    }
    assert_eq!(
        create_status(&fixture.server, session_form("not json", b"archive")?).await?,
        400
    );
    assert!(fixture.started.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn malformed_session_uploads_have_http_errors() -> Result<()> {
    let fixture = start(None).await?;
    let server = &fixture.server;
    let archive = || Part::bytes(&b"archive"[..]).mime_str("application/gzip");
    assert_eq!(
        reqwest::Client::new()
            .post(format!("{}/sessions", server.url))
            .header("content-type", "application/gzip")
            .body("archive")
            .send()
            .await?
            .status(),
        415
    );
    assert_eq!(
        create_status(server, Form::new().text("config", "{}")).await?,
        400
    );
    assert_eq!(
        create_status(server, Form::new().part("archive", archive()?)).await?,
        400
    );
    assert_eq!(
        create_status(server, session_form("{}", b"archive")?.text("extra", "")).await?,
        400
    );
    assert_eq!(
        create_status(server, session_form("{}", b"archive")?.text("config", "{}")).await?,
        400
    );
    assert_eq!(
        create_status(
            server,
            Form::new().text("config", "{}").part(
                "archive",
                Part::bytes(&b"archive"[..]).mime_str("text/plain")?
            )
        )
        .await?,
        415
    );
    assert_eq!(create_status(server, session_form("{}", b"")?).await?, 400);
    assert_eq!(
        create_status(server, session_form("{}", &[0; 2048])?).await?,
        413
    );
    assert!(fixture.started.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn messages_and_resumable_events_use_separate_requests() -> Result<()> {
    let fixture = start(None).await?;
    let server = &fixture.server;
    let client = reqwest::Client::new();
    let created = create_session(server, &client).await?;
    let events_url = format!("{}/threads/{}/events", server.url, created.thread_id);
    let messages_url = format!("{}/threads/{}/messages", server.url, created.thread_id);

    let response = client.get(&events_url).send().await?.error_for_status()?;
    assert!(
        response.headers()["content-type"]
            .to_str()?
            .starts_with("text/event-stream")
    );
    let mut events = Box::pin(sse::events(response));
    for (turn, text) in ["first", "second"].into_iter().enumerate() {
        assert_eq!(
            client
                .post(&messages_url)
                .json(&json!({"message":text}))
                .send()
                .await?
                .status(),
            202
        );
        let expected = [
            Event::TurnStarted,
            Event::MessageStarted {
                message_id: format!("msg_{}", turn + 1),
                role: Role::User,
            },
            Event::TurnFinished {
                outcome: TurnOutcome::Completed,
            },
        ];
        for (index, expected) in expected.into_iter().enumerate() {
            let event = tokio::time::timeout(Duration::from_secs(5), events.next())
                .await?
                .unwrap()?;
            let cursor = (turn * 3 + index + 1) as u64;
            assert_eq!(event.event, "events");
            assert_eq!(event.id, cursor.to_string());
            let batch: EventBatch = serde_json::from_str(&event.data)?;
            assert_eq!(batch.cursor, cursor);
            assert_eq!(batch.events, [expected]);
        }
    }
    drop(events);

    let stop = format!("{}/sessions/{}", server.url, created.session_id);
    assert_eq!(client.delete(&stop).send().await?.status(), 204);
    assert_eq!(client.delete(&stop).send().await?.status(), 204);
    assert_eq!(
        client
            .post(&messages_url)
            .json(&json!({"message":"late"}))
            .send()
            .await?
            .status(),
        409
    );

    let response = client
        .get(format!("{events_url}?after=1"))
        .send()
        .await?
        .error_for_status()?;
    let mut resumed = Box::pin(sse::events(response));
    for cursor in 2..=6 {
        let event = tokio::time::timeout(Duration::from_secs(5), resumed.next())
            .await?
            .unwrap()?;
        assert_eq!(event.id, cursor.to_string());
        assert_eq!(
            serde_json::from_str::<EventBatch>(&event.data)?.cursor,
            cursor
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(5), resumed.next())
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn creation_can_run_concurrently() -> Result<()> {
    let fixture = start(Some(Barrier::new(2))).await?;
    let server = &fixture.server;
    let client = reqwest::Client::new();
    let (a, b) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(
            create_session(server, &client),
            create_session(server, &client)
        )
    })
    .await??;
    assert_ne!(a.session_id, b.session_id);
    assert_ne!(a.thread_id, b.thread_id);
    Ok(())
}

#[tokio::test]
async fn invalid_thread_requests_and_missing_records_have_http_errors() -> Result<()> {
    let fixture = start(None).await?;
    let server = &fixture.server;
    let client = reqwest::Client::new();
    assert_eq!(
        client
            .delete(format!("{}/sessions/missing", server.url))
            .send()
            .await?
            .status(),
        404
    );
    assert_eq!(
        client
            .post(format!("{}/threads/missing/messages", server.url))
            .json(&json!({"message":"hello"}))
            .send()
            .await?
            .status(),
        404
    );
    assert_eq!(
        client
            .get(format!("{}/threads/missing/events", server.url))
            .send()
            .await?
            .status(),
        404
    );

    let created = create_session(server, &client).await?;
    let url = format!("{}/threads/{}", server.url, created.thread_id);
    assert_eq!(
        client
            .get(format!("{url}/events?after=-1"))
            .send()
            .await?
            .status(),
        400
    );
    assert_eq!(
        client
            .post(format!("{url}/messages"))
            .json(&json!({"message":"  "}))
            .send()
            .await?
            .status(),
        400
    );
    Ok(())
}

#[tokio::test]
async fn failed_delivery_is_returned_and_leaves_the_thread_usable() -> Result<()> {
    let fixture = start(None).await?;
    let server = &fixture.server;
    let client = reqwest::Client::new();
    let created = create_session(server, &client).await?;
    let thread = format!("{}/threads/{}", server.url, created.thread_id);
    for (message, status) in [("bad", 500), ("good", 202)] {
        let response = client
            .post(format!("{thread}/messages"))
            .json(&json!({"message":message}))
            .send()
            .await?;
        assert_eq!(response.status(), status);
        if status == 500 {
            assert!(response.text().await?.contains("Injected delivery failure"));
        }
    }

    let response = client
        .get(format!("{thread}/events"))
        .send()
        .await?
        .error_for_status()?;
    let mut events = Box::pin(sse::events(response));
    let mut received = Vec::new();
    while received.len() < 3 {
        let event = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await?
            .unwrap()?;
        assert_eq!(event.event, "events");
        received.extend(serde_json::from_str::<EventBatch>(&event.data)?.events);
    }
    assert!(matches!(
        received.as_slice(),
        [
            Event::TurnStarted,
            Event::MessageStarted {
                role: Role::User,
                ..
            },
            Event::TurnFinished {
                outcome: TurnOutcome::Completed
            },
        ]
    ));
    Ok(())
}
