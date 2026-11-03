mod head;
mod messages;
mod route;
mod stream;
mod task;

use std::sync::atomic::{AtomicU64, Ordering};

use tokio::{sync::mpsc, task::JoinHandle};

pub(super) use self::route::{Destination, HostPattern, Match, Route};
use self::{route::Routed, task::RelayTask};
use super::{
    GuestFault,
    channel::{ChannelEnd, ChannelName},
};

const PIECE: usize = 512 * 1024;

pub(super) struct HttpRelay {
    commands: mpsc::UnboundedSender<Command>,
    next_route: AtomicU64,
    task: JoinHandle<GuestFault>,
}

pub(super) struct HttpRequest {
    pub(super) id: u64,
    pub(super) method: String,
    pub(super) path: String,
    pub(super) headers: Vec<(String, String)>,
    pub(super) body: Vec<u8>,
}

enum Command {
    Add { id: u64, route: Route },
    Remove { id: u64 },
    Data { connection: u64, bytes: Vec<u8> },
    Close { connection: u64 },
}

impl HttpRelay {
    pub(super) fn channel() -> ChannelName {
        ChannelName("http".into())
    }

    pub(super) fn start(channel: ChannelEnd) -> HttpRelay {
        let (commands, task) = RelayTask::spawn(channel);

        HttpRelay {
            commands,
            next_route: AtomicU64::new(0),
            task,
        }
    }

    pub(super) fn add(&self, route: Route) -> Routed {
        let id = self.next_route.fetch_add(1, Ordering::Relaxed);
        let _ = self.commands.send(Command::Add { id, route });

        Routed {
            id,
            commands: self.commands.clone(),
        }
    }

    pub(super) fn respond(&self, id: u64, status: u16, headers: &[(&str, &str)]) {
        let mut head = format!("HTTP/1.1 {status} \r\n");
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("transfer-encoding: chunked\r\nconnection: close\r\n\r\n");
        self.write(id, head.into_bytes());
    }

    pub(super) fn body(&self, id: u64, bytes: &[u8]) {
        for piece in bytes.chunks(PIECE) {
            let mut chunk = format!("{:x}\r\n", piece.len()).into_bytes();
            chunk.extend_from_slice(piece);
            chunk.extend_from_slice(b"\r\n");
            self.write(id, chunk);
        }
    }

    pub(super) fn end(&self, id: u64) {
        self.write(id, b"0\r\n\r\n".to_vec());
        let _ = self.commands.send(Command::Close { connection: id });
    }

    pub(super) async fn ended(&mut self) -> GuestFault {
        (&mut self.task)
            .await
            .expect("The relay's task doesn't panic")
    }

    fn write(&self, connection: u64, bytes: Vec<u8>) {
        let _ = self.commands.send(Command::Data { connection, bytes });
    }
}

impl Drop for HttpRelay {
    fn drop(&mut self) {
        self.task.abort();
    }
}
