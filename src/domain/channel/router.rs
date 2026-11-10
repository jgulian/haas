use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use serde::Deserialize;
use socket2::Socket;
use tokio::{io::BufReader, sync::mpsc};

use super::{
    link::Reader,
    stream::{LineRead, Stream, read_line},
};
use crate::domain::Fault;

/// The first line of every connection: the channel it is for.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    channel: String,
}

/// Reads each connection's first line and hands the connection to its channel's link. A guest
/// program that connects and never finishes its first line holds up only its own VM's later
/// connections.
pub(super) async fn route(
    mut connections: mpsc::Receiver<Socket>,
    links: Arc<Mutex<HashMap<String, mpsc::Sender<Reader>>>>,
) -> Result<(), Fault> {
    while let Some(socket) = connections.recv().await {
        let mut reader = BufReader::new(Stream::new(socket));
        let mut line = Vec::new();
        match read_line(&mut reader, &mut line).await {
            Ok(LineRead::Line) => {}
            Ok(LineRead::Oversize) => {
                return Err(Fault::Guest("channel: A first line over the limit"));
            }
            Ok(LineRead::Closed) | Err(_) => continue,
        }
        let hello: Hello = serde_json::from_slice(&line)
            .map_err(|_| Fault::Guest("channel: A first line that isn't a hello"))?;
        let sockets = links
            .lock()
            .unwrap()
            .get(&hello.channel)
            .cloned()
            .ok_or(Fault::Guest("channel: A hello for a channel nobody opened"))?;
        // The link may have ended on a fault, which it reported.
        let _ = sockets.send(reader).await;
    }

    Ok(())
}
