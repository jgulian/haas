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
    database::{Database, SqliteStore, WorkspaceRecord, WorkspaceState},
    harness::{Event, EventBatch, EventDecoder, HarnessManager, TurnOutcome},
    session::{SessionCreated, SessionManager, router as session_router},
    tools::ToolOutput,
    workspace::{WorkspaceData, WorkspaceManager},
};
use serde_json::{Value, json};
use server::Server;
use tempfile::TempDir;
use tokio::sync::Barrier;

struct Harness {
    next: AtomicUsize,
    sessions: Mutex<HashMap<String, String>>,
    database: Database,
}

struct Decoder;

impl EventDecoder for Decoder {
    fn decode(&mut self, value: &Value) -> Result<Vec<Event>> {
        anyhow::ensure!(value["message"] != "bad", "Injected conversion failure");
        Ok(vec![
            Event::Compacted,
            Event::TurnFinished {
                outcome: TurnOutcome::Completed,
            },
        ])
    }
}

#[async_trait]
impl HarnessManager for Harness {
    async fn start_thread(&self, _: haas::harness::ThreadOptions) -> Result<String> {
        Ok(self.next.fetch_add(1, Ordering::SeqCst).to_string())
    }

    async fn stop_thread(&self, id: &str) -> Result<()> {
        self.sessions.lock().unwrap().remove(id);
        Ok(())
    }

    async fn send(&self, id: &str, message: &str) -> Result<()> {
        let session_id = self.sessions.lock().unwrap()[id].clone();
        let session = self.database.session(&session_id).await?.unwrap();
        for thread in session.threads().await? {
            if thread.record().harness_thread_id == id {
                thread
                    .append_events(vec![json!({"message": message})])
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

    fn decoder(&self, _: &str) -> Box<dyn EventDecoder> {
        Box::new(Decoder)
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

async fn start(create_barrier: Option<Barrier>) -> Result<(Server, TempDir)> {
    let directory = tempfile::tempdir()?;
    let database = Database::new(SqliteStore::open(directory.path().join("haas.sqlite")).await?);
    let workspaces = Workspaces {
        database: database.clone(),
        next: AtomicUsize::new(0),
        create_barrier,
    };
    let manager = Arc::new(SessionManager::new(
        database.clone(),
        Box::new(Harness {
            next: AtomicUsize::new(0),
            sessions: Mutex::new(HashMap::new()),
            database: database.clone(),
        }),
        workspaces,
    ));
    let server = Server::start(session_router(manager, 32)).await?;
    Ok((server, directory))
}

async fn create_session(server: &Server, client: &reqwest::Client) -> Result<SessionCreated> {
    let response = client
        .post(format!("{}/sessions?harness=opencode", server.url))
        .header("content-type", "application/gzip")
        .body("archive")
        .send()
        .await?;
    assert_eq!(response.status(), 201);
    Ok(response.json().await?)
}

#[tokio::test]
async fn messages_and_resumable_events_use_separate_requests() -> Result<()> {
    let (server, _directory) = start(None).await?;
    let client = reqwest::Client::new();
    let created = create_session(&server, &client).await?;
    let events_url = format!("{}/threads/{}/events", server.url, created.thread_id);
    let messages_url = format!("{}/threads/{}/messages", server.url, created.thread_id);

    let response = client.get(&events_url).send().await?.error_for_status()?;
    assert!(
        response.headers()["content-type"]
            .to_str()?
            .starts_with("text/event-stream")
    );
    let mut events = Box::pin(sse::events(response));
    for (index, text) in ["first", "second"].into_iter().enumerate() {
        assert_eq!(
            client
                .post(&messages_url)
                .json(&json!({"message":text}))
                .send()
                .await?
                .status(),
            202
        );
        let event = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await?
            .unwrap()?;
        assert_eq!(event.event, "events");
        assert_eq!(event.id, (index + 1).to_string());
        let batch: EventBatch = serde_json::from_str(&event.data)?;
        assert_eq!(batch.cursor, index as u64 + 1);
        assert_eq!(
            batch.events,
            vec![
                Event::Compacted,
                Event::TurnFinished {
                    outcome: TurnOutcome::Completed,
                },
            ]
        );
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
    let second = tokio::time::timeout(Duration::from_secs(5), resumed.next())
        .await?
        .unwrap()?;
    assert_eq!(second.id, "2");
    assert_eq!(serde_json::from_str::<EventBatch>(&second.data)?.cursor, 2);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), resumed.next())
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn creation_can_run_concurrently() -> Result<()> {
    let (server, _directory) = start(Some(Barrier::new(2))).await?;
    let client = reqwest::Client::new();
    let (a, b) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(
            create_session(&server, &client),
            create_session(&server, &client)
        )
    })
    .await??;
    assert_ne!(a.session_id, b.session_id);
    assert_ne!(a.thread_id, b.thread_id);
    Ok(())
}

#[tokio::test]
async fn invalid_requests_and_missing_records_have_http_errors() -> Result<()> {
    let (server, _directory) = start(None).await?;
    let client = reqwest::Client::new();
    let create = format!("{}/sessions?harness=opencode", server.url);
    assert_eq!(
        client.post(&create).body("archive").send().await?.status(),
        415
    );
    assert_eq!(
        client
            .post(&create)
            .header("content-type", "application/gzip")
            .body("")
            .send()
            .await?
            .status(),
        400
    );
    assert_eq!(
        client
            .post(&create)
            .header("content-type", "application/gzip")
            .body(vec![0; 33])
            .send()
            .await?
            .status(),
        413
    );
    assert_eq!(
        client
            .post(format!("{}/sessions?harness=unknown", server.url))
            .body("archive")
            .send()
            .await?
            .status(),
        400
    );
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

    let created = create_session(&server, &client).await?;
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
async fn event_conversion_failure_is_reported_and_closes_the_stream() -> Result<()> {
    let (server, _directory) = start(None).await?;
    let client = reqwest::Client::new();
    let created = create_session(&server, &client).await?;
    let thread = format!("{}/threads/{}", server.url, created.thread_id);
    assert_eq!(
        client
            .post(format!("{thread}/messages"))
            .json(&json!({"message":"bad"}))
            .send()
            .await?
            .status(),
        202
    );

    let response = client
        .get(format!("{thread}/events"))
        .send()
        .await?
        .error_for_status()?;
    let mut events = Box::pin(sse::events(response));
    let error = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await?
        .unwrap()?;
    assert_eq!(error.event, "error");
    assert!(error.id.is_empty());
    assert!(error.data.contains("Injected conversion failure"));
    assert!(
        tokio::time::timeout(Duration::from_secs(5), events.next())
            .await?
            .is_none()
    );
    Ok(())
}
