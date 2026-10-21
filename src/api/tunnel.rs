//! The websockets through which a client holds a workspace's tunnel: the control websocket,
//! which announces each connection the guest opens to a routed address, and a websocket per
//! stream, which carries one connection's bytes. Each connects to the tunnel listener of the
//! workspace service holding the workspace, which its lease advertises. Start at [`control`].
//!
//! A stream websocket carries bytes in binary messages. An empty binary message ends the
//! sender's direction, and once both directions have ended the API closes the websocket
//! normally. Any other close, or a text message, resets the connection.

use std::{net::SocketAddr, num::NonZeroU16};

use anyhow::{Result, bail};
use axum::{
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket, close_code},
    },
    http::StatusCode,
    response::Response as HttpResponse,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};
use tracing::instrument;
use utoipa::ToSchema;

use super::{
    SUPERSEDED,
    error::{ApiError, ErrorBody},
};
use crate::{
    database::{Database, Signal, WorkspaceId},
    workspace::capabilities::network::{ControlEvent, TunnelHeader, TunnelOpen},
};

/// The close code telling a client that its stream was reset.
const RESET: u16 = 4001;

/// The most bytes one binary message from the workspace service carries.
const CHUNK_SIZE: usize = 64 * 1024;

/// A message on the tunnel's control websocket.
#[derive(Serialize, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum TunnelMessage {
    /// The guest connected from `source` to `destination`, one of the workspace's routes. Open
    /// `/workspaces/{id}/tunnel/streams/{stream}` promptly to carry the connection: the guest's
    /// connection is reset if its stream isn't opened soon.
    #[schema(title = "OpenedStream")]
    Stream {
        stream: u64,
        #[schema(value_type = String)]
        source: SocketAddr,
        #[schema(value_type = String)]
        destination: SocketAddr,
    },
}

/// Holds the workspace's tunnel until the client closes the websocket, sending a
/// `TunnelMessage` for each connection the guest opens to one of the workspace's routes. A
/// newer connection takes the tunnel and closes this one with code 4000. While no workspace
/// service runs the workspace, the guest opens no connection, and the websocket waits.
#[utoipa::path(
    get,
    path = "/workspaces/{id}/tunnel",
    operation_id = "hold_tunnel",
    params(("id" = WorkspaceId, Path)),
    responses(
        (status = 101, description = "Switched to the websocket"),
        (status = 404, body = ErrorBody, description = "No such workspace"),
    ),
)]
pub(super) async fn control(
    State(database): State<Database>,
    Path(id): Path<WorkspaceId>,
    upgrade: WebSocketUpgrade,
) -> Result<HttpResponse, ApiError> {
    if database.workspace(id).await?.is_none() {
        return Err(ApiError::not_found("No such workspace"));
    }

    Ok(upgrade.on_upgrade(move |socket| async move {
        if let Err(error) = hold(&database, id, socket).await {
            tracing::warn!("Tunnel control connection ended: {error:#}");
        }
    }))
}

/// Carries the connection the control websocket announced as `stream`.
#[utoipa::path(
    get,
    path = "/workspaces/{id}/tunnel/streams/{stream}",
    operation_id = "open_tunnel_stream",
    params(("id" = WorkspaceId, Path), ("stream" = u64, Path)),
    responses(
        (status = 101, description = "Switched to the websocket"),
        (status = 409, body = ErrorBody, description = "No workspace service runs the workspace"),
        (status = 502, body = ErrorBody, description = "The workspace service is unreachable"),
    ),
)]
#[instrument(skip_all)]
pub(super) async fn stream(
    State(database): State<Database>,
    Path((id, stream)): Path<(WorkspaceId, u64)>,
    upgrade: WebSocketUpgrade,
) -> Result<HttpResponse, ApiError> {
    carry(&database, id, TunnelOpen::Stream(stream), upgrade).await
}

/// Carries a new connection to `port` on the workspace's guest, from the guest's gateway. A
/// guest that isn't running, or refuses the port, resets it.
#[utoipa::path(
    get,
    path = "/workspaces/{id}/tunnel/ports/{port}",
    operation_id = "open_tunnel_port",
    params(("id" = WorkspaceId, Path), ("port" = u16, Path, minimum = 1)),
    responses(
        (status = 101, description = "Switched to the websocket"),
        (status = 409, body = ErrorBody, description = "No workspace service runs the workspace"),
        (status = 502, body = ErrorBody, description = "The workspace service is unreachable"),
    ),
)]
#[instrument(skip_all)]
pub(super) async fn port(
    State(database): State<Database>,
    Path((id, port)): Path<(WorkspaceId, NonZeroU16)>,
    upgrade: WebSocketUpgrade,
) -> Result<HttpResponse, ApiError> {
    carry(&database, id, TunnelOpen::Port(port), upgrade).await
}

/// Opens `open` on the workspace's tunnel listener and carries it over the websocket.
///
/// # Errors
/// - No workspace service holds the workspace, or its listener can't be reached.
async fn carry(
    database: &Database,
    workspace: WorkspaceId,
    open: TunnelOpen,
    upgrade: WebSocketUpgrade,
) -> Result<HttpResponse, ApiError> {
    let Some(address) = database.workspace_tunnel(workspace).await? else {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "No workspace service runs the workspace",
        ));
    };
    let connection = TunnelHeader { workspace, open }
        .connect(address)
        .await
        .map_err(|error| {
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                format!("The workspace service is unreachable: {error:#}"),
            )
        })?;

    Ok(upgrade.on_upgrade(move |socket| splice(socket, connection)))
}

/// Follows the workspace's tunnel from one holder to the next, relaying each announced stream
/// to the client, until the client closes `socket` or a newer control connection supersedes it.
/// While no holder can be reached, it waits for the workspace to change, as a new holder's
/// claim and tunnel address do.
///
/// # Errors
/// - The database or the websocket fails.
#[instrument(skip_all)]
async fn hold(database: &Database, workspace: WorkspaceId, socket: WebSocket) -> Result<()> {
    let (mut sink, mut client) = socket.split();
    let header = TunnelHeader {
        workspace,
        open: TunnelOpen::Control,
    };
    let follow = async {
        let mut changes = database.subscribe();
        loop {
            if let Some(address) = database.workspace_tunnel(workspace).await?
                && let Ok(connection) = header.connect(address).await
            {
                let mut lines = BufReader::new(connection).lines();
                // A failed connection ends like a closed one: the holder is gone.
                while let Ok(Some(line)) = lines.next_line().await {
                    let event = serde_json::from_str(&line)
                        .expect("The workspace service writes control events");
                    match event {
                        ControlEvent::Stream {
                            stream,
                            source,
                            destination,
                        } => {
                            let message = TunnelMessage::Stream {
                                stream,
                                source,
                                destination,
                            };
                            let text = serde_json::to_string(&message)
                                .expect("A tunnel message serializes");
                            sink.send(Message::Text(text.into())).await?;
                        }
                        ControlEvent::Superseded => {
                            sink.send(Message::Close(Some(CloseFrame {
                                code: SUPERSEDED,
                                reason: "A newer connection took the workspace's tunnel".into(),
                            })))
                            .await?;
                            return anyhow::Ok(());
                        }
                    }
                }
            }
            changes
                .changed(|signal| signal == Signal::Workspace(workspace), None)
                .await?;
        }
    };
    // The client sends nothing; the websocket's end is the client closing it.
    let closed = async { while let Some(Ok(_)) = client.next().await {} };

    tokio::select! {
        followed = follow => followed,
        () = closed => Ok(()),
    }
}

/// Carries bytes between `socket` and `connection` until both directions end, closing the
/// websocket normally then. A reset on either side resets the other: the websocket closes
/// with [`RESET`], or the connection with a TCP reset.
async fn splice(socket: WebSocket, connection: TcpStream) {
    let (mut sink, mut client) = socket.split();
    let (mut reader, mut writer) = connection.into_split();
    let to_service = async {
        loop {
            match client.next().await {
                Some(Ok(Message::Binary(bytes))) if bytes.is_empty() => {
                    writer.shutdown().await?;
                    return anyhow::Ok(());
                }
                Some(Ok(Message::Binary(bytes))) => writer.write_all(&bytes).await?,
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                _ => bail!("The client reset the stream"),
            }
        }
    };
    let to_client = async {
        let mut buffer = vec![0; CHUNK_SIZE];
        loop {
            let length = reader.read(&mut buffer).await?;
            // An empty message at the connection's end ends this direction.
            sink.send(Message::Binary(Bytes::copy_from_slice(&buffer[..length])))
                .await?;
            if length == 0 {
                return anyhow::Ok(());
            }
        }
    };

    let (code, reason) = match tokio::try_join!(to_service, to_client) {
        Ok(_) => (close_code::NORMAL, ""),
        Err(_) => {
            let connection = reader
                .reunite(writer)
                .expect("The halves come from one connection");
            // Closing without lingering sends a reset; a connection that already failed has
            // nothing left to reset.
            let _ = connection.set_zero_linger();
            (RESET, "The stream was reset")
        }
    };
    // A client that is already gone has nothing left to close.
    let _ = sink
        .send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        })))
        .await;
}
