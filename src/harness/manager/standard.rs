//! The model calls of threads on the standard endpoint ([`HarnessEndpoint::Standard`]): the
//! harness manager sends each one's logged request upstream, signed with its own API key, once
//! the workspace's consistency lets the request be answered, and appends the stream's events as
//! its answer. The key never leaves the host: the harness's provider in the microVM signs
//! nothing. Start at [`Upstream::answer`].
//!
//! Known gap: a call the endpoint refuses or cuts off is answered with a single `error` event,
//! which ends the harness's turn; it should pause the microVM until the endpoint is back
//! instead.
//!
//! [`HarnessEndpoint::Standard`]: crate::database::HarnessEndpoint::Standard

use anyhow::Result;
use futures_util::StreamExt;
use reqwest::Client;
use serde_json::{Value, json};

use crate::{
    database::{Database, EventId, Signal, Target, ThreadId, TreeLease},
    harness::contract::Response,
};

/// The Responses API standard threads' model calls go to.
#[derive(Clone, Debug)]
pub(super) struct Upstream {
    /// The base URL, to which `/responses` is added.
    pub(super) url: String,
    /// Sent as the bearer token, when there is one.
    pub(super) key: Option<String>,
}

impl Upstream {
    /// Waits until nothing before `request`, a model request in `thread`, waits for a checkpoint
    /// any more, sends `body` and appends what came back as the request's answer. A rollback or
    /// a dead thread leaves nothing to answer, which is fine.
    ///
    /// # Errors
    /// The database fails.
    pub(super) async fn answer(
        &self,
        client: &Client,
        database: &Database,
        lease: &TreeLease,
        thread: ThreadId,
        request: EventId,
        body: &Value,
    ) -> Result<()> {
        let workspace = lease.root().workspace_id;
        let mut changes = database.subscribe();
        while lease
            .waits_for_checkpoint(thread, Target::Model, Some(request))
            .await?
        {
            changes
                .changed(|signal| signal == Signal::Workspace(workspace), None)
                .await?;
        }
        let events = self.send(client, body).await;
        let answer = serde_json::to_value(Response::Model { events })?;
        database
            .append_response(thread, Some(request), &answer)
            .await?;
        Ok(())
    }

    /// Sends `body` and returns the `data` of each server-sent event of the reply, in order. A
    /// call that fails, refused or cut off, is answered with a single `error` event, as a
    /// client's would be.
    async fn send(&self, client: &Client, body: &Value) -> Vec<Value> {
        match self.stream(client, body).await {
            Ok(events) => events,
            Err(message) => vec![json!({ "type": "error", "message": message })],
        }
    }

    /// # Errors
    /// The endpoint refuses the call or can't be reached, or the stream breaks off or holds an
    /// event that isn't JSON. The endpoint is untrusted.
    async fn stream(&self, client: &Client, body: &Value) -> Result<Vec<Value>, String> {
        let url = format!("{}/responses", self.url.trim_end_matches('/'));
        let mut call = client.post(&url).json(body);
        if let Some(key) = &self.key {
            call = call.bearer_auth(key);
        }
        let response = call
            .send()
            .await
            .map_err(|error| format!("Send the model call to {url}: {error}"))?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(format!("{url} answered {status}: {text}"));
        }
        let mut events = Vec::new();
        let mut pending = String::new();
        let mut chunks = response.bytes_stream();
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk.map_err(|error| format!("Read the model stream: {error}"))?;
            pending.push_str(&String::from_utf8_lossy(&chunk).replace("\r\n", "\n"));
            while let Some(end) = pending.find("\n\n") {
                let block: String = pending.drain(..end + 2).collect();
                events.extend(sse_data(&block)?);
            }
        }
        events.extend(sse_data(&pending)?);
        Ok(events)
    }
}

/// The JSON `data` of one server-sent event, or `None` for an event without any or the stream's
/// `[DONE]`.
fn sse_data(block: &str) -> Result<Option<Value>, String> {
    let data: Vec<&str> = block
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|data| data.strip_prefix(' ').unwrap_or(data))
        .collect();
    if data.is_empty() || data == ["[DONE]"] {
        return Ok(None);
    }
    serde_json::from_str(&data.join("\n"))
        .map(Some)
        .map_err(|error| format!("The model stream sent an event that is not JSON: {error}"))
}
