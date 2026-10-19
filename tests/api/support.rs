//! A served API over a temporary database and file store, a websocket client, and a stand-in
//! for the harness manager.

use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use haas::{
    api,
    database::{Commit, Database, EventId, NewEntry, ThreadId},
    file_store::{FileStore, LocalFileStore},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{net::TcpListener, time::timeout};

use super::postgres::ScratchDatabase;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

const LEASE: Duration = Duration::from_secs(30);
const PATIENCE: Duration = Duration::from_secs(5);

/// An API router served on a local port. Clones share the server.
#[derive(Clone)]
pub(super) struct Server {
    pub(super) database: Database,
    pub(super) file_store: Arc<dyn FileStore>,
    base: String,
    http: reqwest::Client,
    _directory: Arc<TempDir>,
    _scratch: Arc<ScratchDatabase>,
}

impl Server {
    pub(super) async fn start() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let scratch = ScratchDatabase::create(None).await;
        let database = Database::open(&scratch.url()).await?;
        let file_store = Arc::new(LocalFileStore::open(directory.path().join("store"))?);

        Self::serve(database, file_store, Arc::new(directory), Arc::new(scratch)).await
    }

    /// Another router on the same database and store, standing in for a second API process.
    pub(super) async fn another(&self) -> Result<Self> {
        Self::serve(
            self.database.clone(),
            self.file_store.clone(),
            self._directory.clone(),
            self._scratch.clone(),
        )
        .await
    }

    async fn serve(
        database: Database,
        file_store: Arc<dyn FileStore>,
        directory: Arc<TempDir>,
        scratch: Arc<ScratchDatabase>,
    ) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let listen = listener.local_addr()?;
        let router = api::router(database.clone(), file_store.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });

        Ok(Self {
            database,
            file_store,
            base: format!("http://{listen}"),
            http: reqwest::Client::new(),
            _directory: directory,
            _scratch: scratch,
        })
    }

    pub(super) async fn post(&self, path: &str, body: Value) -> Result<(u16, Value)> {
        let response = self
            .http
            .post(format!("{}{path}", self.base))
            .json(&body)
            .send()
            .await?;

        Ok((response.status().as_u16(), response.json().await?))
    }

    pub(super) async fn delete(&self, path: &str) -> Result<u16> {
        let response = self
            .http
            .delete(format!("{}{path}", self.base))
            .send()
            .await?;

        Ok(response.status().as_u16())
    }

    pub(super) async fn get(&self, path: &str) -> Result<(u16, Value)> {
        let response = self.http.get(format!("{}{path}", self.base)).send().await?;

        Ok((response.status().as_u16(), response.json().await?))
    }

    /// Posts a multipart workspace request with `config` and an optional archive.
    pub(super) async fn post_workspace(
        &self,
        config: Value,
        archive: Option<&[u8]>,
    ) -> Result<(u16, Value)> {
        let mut form = reqwest::multipart::Form::new().text("config", config.to_string());
        if let Some(archive) = archive {
            form = form.part(
                "archive",
                reqwest::multipart::Part::bytes(archive.to_vec()).file_name("archive.tar.gz"),
            );
        }
        let response = self
            .http
            .post(format!("{}/workspaces", self.base))
            .multipart(form)
            .send()
            .await?;

        Ok((response.status().as_u16(), response.json().await?))
    }

    pub(super) async fn create_workspace(&self, config: Value) -> Result<i64> {
        let (status, body) = self.post_workspace(config, None).await?;
        ensure!(status == 201, "create workspace: {status} {body}");

        Ok(body["workspace_id"].as_i64().unwrap())
    }

    pub(super) async fn create_thread(&self, workspace: i64, tools: Value) -> Result<i64> {
        let (status, body) = self
            .post(
                "/threads",
                json!({
                    "workspace_id": workspace,
                    "harness": "hermes",
                    "tools": tools,
                    "metadata": { "model": "gpt-5" },
                }),
            )
            .await?;
        ensure!(status == 201, "create thread: {status} {body}");

        Ok(body["thread_id"].as_i64().unwrap())
    }

    pub(super) async fn log(&self, thread: i64, after: i64) -> Result<Value> {
        let (status, body) = self
            .get(&format!("/threads/{thread}/log?after={after}"))
            .await?;
        ensure!(status == 200, "log: {status} {body}");

        Ok(body)
    }

    pub(super) async fn connect(&self) -> Result<Socket> {
        let url = format!("{}/responder", self.base.replacen("http", "ws", 1));
        let (stream, _) = connect_async(url).await?;

        Ok(Socket { stream })
    }

    /// Connects and subscribes to `workspaces` for every target.
    pub(super) async fn subscribe(&self, workspaces: &[i64]) -> Result<Socket> {
        let mut socket = self.connect().await?;
        socket
            .send_json(json!({ "type": "subscribe", "workspaces": workspaces }))
            .await?;
        let reply = socket.next_json().await?;
        ensure!(reply == json!({ "type": "subscribed" }), "{reply}");

        Ok(socket)
    }
}

/// A websocket client connection to the responder endpoint.
pub(super) struct Socket {
    stream: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
}

impl Socket {
    pub(super) async fn send_json(&mut self, message: Value) -> Result<()> {
        self.stream
            .send(Message::Text(message.to_string().into()))
            .await?;

        Ok(())
    }

    /// The next message, which must be JSON text.
    pub(super) async fn next_json(&mut self) -> Result<Value> {
        match self.next().await? {
            Some(Message::Text(text)) => Ok(serde_json::from_str(&text)?),
            other => bail!("expected a JSON message, got {other:?}"),
        }
    }

    /// Waits for the server to close the connection, returning the close code.
    pub(super) async fn next_close(&mut self) -> Result<Option<u16>> {
        match self.next().await? {
            Some(Message::Close(frame)) => Ok(frame.map(|frame| frame.code.into())),
            None => Ok(None),
            other => bail!("expected a close, got {other:?}"),
        }
    }

    /// Checks that nothing arrives for a few polls.
    pub(super) async fn expect_silence(&mut self) -> Result<()> {
        match timeout(Duration::from_millis(500), self.next()).await {
            Err(_) => Ok(()),
            Ok(message) => bail!("expected silence, got {:?}", message?),
        }
    }

    async fn next(&mut self) -> Result<Option<Message>> {
        loop {
            let message = timeout(PATIENCE, self.stream.next())
                .await
                .context("Nothing arrived on the websocket")?;
            match message {
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                Some(message) => return Ok(Some(message?)),
                None => return Ok(None),
            }
        }
    }
}

/// Plays the harness manager: claims the thread's tree, which must have a new response, and
/// commits `entries` after the thread's whole log.
pub(super) async fn harness_writes(
    database: &Database,
    thread: ThreadId,
    entries: Vec<NewEntry>,
) -> Result<Vec<EventId>> {
    let lease = database
        .claim_tree("harness", LEASE)
        .await?
        .context("The thread has no work for the harness")?;
    ensure!(
        lease.threads().any(|leased| leased.id == thread),
        "Claimed another tree"
    );
    let log = database.read_log(thread, EventId(0), 10_000).await?;
    let through = log.last().map_or(EventId(0), |row| row.event_id);

    match lease.commit(thread, through, entries, true).await? {
        Commit::Committed { ids, .. } => Ok(ids),
        other => bail!("The harness commit failed: {other:?}"),
    }
}
