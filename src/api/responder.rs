//! The websocket through which a client answers the model, client and MCP requests of its
//! workspaces' threads. A connection subscribes once, becomes its workspaces' only responder,
//! and then polls the database: it sends each open request once, withdraws requests that are
//! no longer open, and writes the client's answers as responses. Start at [`Responder`].

use std::{collections::HashSet, ops::ControlFlow};

use anyhow::Result;
use axum::{
    extract::{
        State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    response::Response as HttpResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::{MissedTickBehavior, interval};
use uuid::Uuid;

use super::POLL_INTERVAL;
use crate::{
    database::{
        Append, Database, EntryType, EventId, PendingRequest, Target, ThreadId, WorkspaceId,
    },
    harness::{
        Event,
        contract::{Log, Response},
    },
    service::Shared,
};

/// The close code telling a client that a newer connection took one of its workspaces. It
/// shouldn't reconnect, or the two would take the workspaces from each other forever.
const SUPERSEDED: u16 = 4000;

/// How many log rows to read at a time when looking for rows that close requests.
const PAGE: i64 = 1000;

/// One subscribed websocket connection. Its methods take `&mut self` even when they only read,
/// because `WebSocket` isn't `Sync` and the connection's future must be `Send`.
pub(super) struct Responder {
    database: Database,
    socket: WebSocket,
    /// The connection's ID in `workspaces.responder`.
    id: String,
    workspaces: Vec<WorkspaceId>,
    targets: Vec<Target>,
    /// Requests sent on this connection that were still open at the last poll.
    sent: HashSet<(ThreadId, EventId)>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum ClientMessage {
    Subscribe {
        workspaces: Vec<WorkspaceId>,
        #[serde(default = "ClientMessage::default_targets")]
        targets: Vec<Target>,
    },
    Answer {
        thread_id: ThreadId,
        request_id: EventId,
        data: Value,
    },
}

impl ClientMessage {
    fn default_targets() -> Vec<Target> {
        vec![Target::Model, Target::Client, Target::Mcp]
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ServerMessage {
    Subscribed,
    Error {
        message: String,
    },
    Request {
        workspace_id: WorkspaceId,
        thread_id: ThreadId,
        request_id: EventId,
        target: Target,
        data: Value,
    },
    Withdrawn {
        thread_id: ThreadId,
        request_id: EventId,
    },
    Accepted {
        thread_id: ThreadId,
        request_id: EventId,
    },
    Rejected {
        thread_id: ThreadId,
        request_id: EventId,
        reason: Rejection,
    },
}

/// Why an answer wasn't written.
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Rejection {
    /// The request was answered, rolled back or closed, or never existed.
    NotPending,
    ThreadDead,
    /// The answer doesn't fit the request, or the request is outside the subscription.
    Invalid,
}

impl Responder {
    /// `GET /responder`: upgrades to the websocket. The connection ends when the client
    /// leaves, sends something invalid, or loses a workspace to a newer connection, and on a
    /// database error.
    pub(super) async fn connect(
        State(shared): State<Shared>,
        upgrade: WebSocketUpgrade,
    ) -> HttpResponse {
        upgrade.on_upgrade(|socket| async move {
            if let Err(error) = Self::serve(shared.database, socket).await {
                tracing::warn!("Responder connection ended: {error:#}");
            }
        })
    }

    async fn serve(database: Database, socket: WebSocket) -> Result<()> {
        let Some(mut responder) = Self::subscribe(database, socket).await? else {
            return Ok(());
        };
        let mut poll = interval(POLL_INTERVAL);
        poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let flow = tokio::select! {
                message = responder.socket.recv() => match message {
                    Some(Ok(Message::Text(text))) => responder.receive(&text).await?,
                    Some(Ok(Message::Binary(_))) => {
                        responder.refuse("Messages must be JSON text").await?
                    }
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => ControlFlow::Continue(()),
                    Some(Ok(Message::Close(_)) | Err(_)) | None => ControlFlow::Break(()),
                },
                _ = poll.tick() => responder.poll().await?,
            };
            if flow.is_break() {
                return Ok(());
            }
        }
    }

    /// Reads the first message, which must subscribe, and takes the named workspaces.
    /// Returns `None` after refusing the connection.
    async fn subscribe(database: Database, mut socket: WebSocket) -> Result<Option<Self>> {
        let subscription = match socket.recv().await {
            Some(Ok(Message::Text(text))) => serde_json::from_str::<ClientMessage>(&text).ok(),
            _ => None,
        };
        let Some(ClientMessage::Subscribe {
            workspaces,
            targets,
        }) = subscription
        else {
            return Self::refuse_socket(socket, "Expected a subscribe message").await;
        };
        if workspaces.is_empty()
            || targets.is_empty()
            || targets
                .iter()
                .any(|target| matches!(target, Target::Workspace | Target::Thread))
        {
            return Self::refuse_socket(
                socket,
                "Subscribe to at least one workspace and some of model, client and mcp",
            )
            .await;
        }

        let id = Uuid::new_v4().to_string();
        if !database.take_responder(&workspaces, &id).await? {
            return Self::refuse_socket(socket, "A workspace is missing or dead").await;
        }
        let mut responder = Self {
            database,
            socket,
            id,
            workspaces,
            targets,
            sent: HashSet::new(),
        };
        responder.send(&ServerMessage::Subscribed).await?;

        Ok(Some(responder))
    }

    async fn receive(&mut self, text: &str) -> Result<ControlFlow<()>> {
        match serde_json::from_str::<ClientMessage>(text) {
            Ok(ClientMessage::Answer {
                thread_id,
                request_id,
                data,
            }) => self.answer(thread_id, request_id, &data).await,
            Ok(ClientMessage::Subscribe { .. }) => self.refuse("Subscribe only once").await,
            Err(error) => self.refuse(&format!("Invalid message: {error}")).await,
        }
    }

    /// Sends newly open requests and withdraws those no longer open.
    async fn poll(&mut self) -> Result<ControlFlow<()>> {
        if !self.owns_workspaces().await? {
            return self.supersede().await;
        }

        let open = self.open_requests().await?;
        let still_open = open
            .iter()
            .map(|request| (request.thread_id, request.request))
            .collect::<HashSet<_>>();
        let withdrawn = self
            .sent
            .difference(&still_open)
            .copied()
            .collect::<Vec<_>>();
        for (thread_id, request_id) in withdrawn {
            self.sent.remove(&(thread_id, request_id));
            self.send(&ServerMessage::Withdrawn {
                thread_id,
                request_id,
            })
            .await?;
        }
        for request in open {
            if self.sent.insert((request.thread_id, request.request)) {
                self.send(&ServerMessage::Request {
                    workspace_id: request.workspace_id,
                    thread_id: request.thread_id,
                    request_id: request.request,
                    target: request.target,
                    data: request.data,
                })
                .await?;
            }
        }

        Ok(ControlFlow::Continue(()))
    }

    /// Unanswered requests of the subscription that no interrupt or turn end has closed.
    async fn open_requests(&mut self) -> Result<Vec<PendingRequest>> {
        let pending = self
            .database
            .pending_requests(&self.id, &self.targets)
            .await?;
        let mut open = Vec::with_capacity(pending.len());
        // Pending requests come ordered by thread, then event.
        for thread in pending.chunk_by(|first, second| first.thread_id == second.thread_id) {
            let closed_through = self
                .latest_closer(thread[0].thread_id, thread[0].request)
                .await?;
            open.extend(
                thread
                    .iter()
                    .filter(|request| request.request > closed_through)
                    .cloned(),
            );
        }

        Ok(open)
    }

    /// The last row after `after` that closes every request before it: an interrupt, or the
    /// harness's turn end. `EventId(0)` when there is none.
    async fn latest_closer(&mut self, thread: ThreadId, mut after: EventId) -> Result<EventId> {
        let mut latest = EventId(0);
        loop {
            let rows = self.database.read_log(thread, after, PAGE).await?;
            for row in &rows {
                let closes = match row.entry_type {
                    EntryType::Response => {
                        row.responds_to.is_none()
                            && matches!(
                                Response::deserialize(&row.data),
                                Ok(Response::Interrupt { .. })
                            )
                    }
                    EntryType::Log => matches!(
                        Option::<Log>::deserialize(&row.data),
                        Ok(Some(Log {
                            event: Some(Event::TurnFinished { .. }),
                            ..
                        }))
                    ),
                    EntryType::Request | EntryType::Rollback => false,
                };
                if closes {
                    latest = row.event_id;
                }
            }
            match rows.last() {
                Some(last) if rows.len() as i64 == PAGE => after = last.event_id,
                _ => return Ok(latest),
            }
        }
    }

    /// Writes the client's answer to an open request, and tells it whether that worked.
    async fn answer(
        &mut self,
        thread_id: ThreadId,
        request_id: EventId,
        data: &Value,
    ) -> Result<ControlFlow<()>> {
        if !self.owns_workspaces().await? {
            return self.supersede().await;
        }

        let rejection = match self.check_answer(thread_id, request_id, data).await? {
            Some(rejection) => Some(rejection),
            None => match self
                .database
                .append_response(thread_id, Some(request_id), data)
                .await?
            {
                Append::Appended(_) => None,
                Append::ThreadNotAlive => Some(Rejection::ThreadDead),
                Append::NotAnswerable => Some(Rejection::NotPending),
            },
        };
        let reply = match rejection {
            Some(reason) => ServerMessage::Rejected {
                thread_id,
                request_id,
                reason,
            },
            None => {
                self.sent.remove(&(thread_id, request_id));
                ServerMessage::Accepted {
                    thread_id,
                    request_id,
                }
            }
        };
        self.send(&reply).await?;

        Ok(ControlFlow::Continue(()))
    }

    /// Why an answer can't be written, if it can't.
    async fn check_answer(
        &mut self,
        thread_id: ThreadId,
        request_id: EventId,
        data: &Value,
    ) -> Result<Option<Rejection>> {
        let Some(thread) = self.database.thread(thread_id).await? else {
            return Ok(Some(Rejection::Invalid));
        };
        if !self.workspaces.contains(&thread.workspace_id) {
            return Ok(Some(Rejection::Invalid));
        }
        if !thread.alive {
            return Ok(Some(Rejection::ThreadDead));
        }

        let request = self
            .database
            .read_log(thread_id, EventId(request_id.0 - 1), 1)
            .await?
            .into_iter()
            .next()
            .filter(|row| row.event_id == request_id && row.entry_type == EntryType::Request);
        let Some(target) = request.and_then(|row| row.target) else {
            return Ok(Some(Rejection::NotPending));
        };
        let fits = matches!(
            (target, Response::deserialize(data)),
            (Target::Model, Ok(Response::ModelResult { .. }))
                | (Target::Client | Target::Mcp, Ok(Response::ToolResult(_)))
        );
        if !self.targets.contains(&target) || !fits {
            return Ok(Some(Rejection::Invalid));
        }
        if self.latest_closer(thread_id, request_id).await? > request_id {
            return Ok(Some(Rejection::NotPending));
        }

        Ok(None)
    }

    async fn owns_workspaces(&mut self) -> Result<bool> {
        let owned = self.database.owned_workspaces(&self.id).await?;

        Ok(self
            .workspaces
            .iter()
            .all(|workspace| owned.contains(workspace)))
    }

    /// Closes the connection because a newer one took one of its workspaces.
    async fn supersede(&mut self) -> Result<ControlFlow<()>> {
        self.socket
            .send(Message::Close(Some(CloseFrame {
                code: SUPERSEDED,
                reason: "superseded".into(),
            })))
            .await?;

        Ok(ControlFlow::Break(()))
    }

    /// Tells the client what it did wrong and closes the connection.
    async fn refuse(&mut self, message: &str) -> Result<ControlFlow<()>> {
        self.send(&ServerMessage::Error {
            message: message.into(),
        })
        .await?;
        self.socket.send(Message::Close(None)).await?;

        Ok(ControlFlow::Break(()))
    }

    /// Refuses a connection that never subscribed.
    async fn refuse_socket(mut socket: WebSocket, message: &str) -> Result<Option<Self>> {
        let error = ServerMessage::Error {
            message: message.into(),
        };
        socket
            .send(Message::Text(serde_json::to_string(&error)?.into()))
            .await?;
        socket.send(Message::Close(None)).await?;

        Ok(None)
    }

    async fn send(&mut self, message: &ServerMessage) -> Result<()> {
        self.socket
            .send(Message::Text(serde_json::to_string(message)?.into()))
            .await?;

        Ok(())
    }
}
