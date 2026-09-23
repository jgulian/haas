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
    harness::{Event, EventBatch, EventDecoder, HarnessManager, HarnessType, TurnOutcome},
    session::{SessionCreated, SessionManager, router as session_router},
    tools::ToolOutput,
    workspace::{WorkspaceData, WorkspaceManager},
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::Barrier, task::JoinHandle};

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
                turn_id: None,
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
            if thread.record().await?.unwrap().harness_thread_id == id {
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

#[derive(Default)]
struct Workspaces {
    database: Option<Database>,
    next: AtomicUsize,
    create_barrier: Option<Barrier>,
}

#[async_trait]
impl WorkspaceManager for Workspaces {
    type Data = WorkspaceData;

    async fn create_workspace(&self, data: WorkspaceData) -> Result<WorkspaceRecord> {
        assert_eq!(tokio::fs::read(data.archive).await?, b"archive");
        if let Some(barrier) = &self.create_barrier {
            barrier.wait().await;
        }

        let record = WorkspaceRecord {
            id: self.next.fetch_add(1, Ordering::SeqCst).to_string(),
            state: WorkspaceState::Live,
        };
        self.database
            .as_ref()
            .unwrap()
            .create_workspace(record.clone())
            .await?;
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

struct Server {
    url: String,
    task: JoinHandle<()>,
}

impl Server {
    async fn new(mut workspaces: Workspaces) -> Result<Self> {
        let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
        workspaces.database = Some(database.clone());
        let manager = Arc::new(SessionManager::new(
            database.clone(),
            HashMap::from([(
                HarnessType::OpenCode,
                Box::new(Harness {
                    next: AtomicUsize::new(0),
                    sessions: Mutex::new(HashMap::new()),
                    database: database.clone(),
                }) as Box<dyn HarnessManager>,
            )]),
            workspaces,
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let app = session_router(manager, database, 32);
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        Ok(Self { url, task })
    }

    async fn create(&self, client: &reqwest::Client) -> Result<SessionCreated> {
        let response = client
            .post(format!("{}/sessions?harness=opencode", self.url))
            .header("content-type", "application/gzip")
            .body("archive")
            .send()
            .await?;
        assert_eq!(response.status(), 201);
        Ok(response.json().await?)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn messages_and_resumable_events_use_separate_requests() -> Result<()> {
    let server = Server::new(Workspaces::default()).await?;
    let client = reqwest::Client::new();
    let created = server.create(&client).await?;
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
                    turn_id: None,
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
    let server = Server::new(Workspaces {
        create_barrier: Some(Barrier::new(2)),
        ..Default::default()
    })
    .await?;
    let client = reqwest::Client::new();
    let (a, b) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(server.create(&client), server.create(&client))
    })
    .await??;
    assert_ne!(a.session_id, b.session_id);
    assert_ne!(a.thread_id, b.thread_id);
    Ok(())
}

#[tokio::test]
async fn invalid_requests_and_missing_records_have_http_errors() -> Result<()> {
    let server = Server::new(Workspaces::default()).await?;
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

    let created = server.create(&client).await?;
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
    let server = Server::new(Workspaces::default()).await?;
    let client = reqwest::Client::new();
    let created = server.create(&client).await?;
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
