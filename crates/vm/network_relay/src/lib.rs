mod head;
mod messages;
mod route;
mod stream;
mod task;

use std::{
    collections::BTreeSet,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::{sync::mpsc, task::JoinHandle};

use self::task::RelayTask;
pub use self::{
    route::{Destination, HostPattern, Match, Route, Routed},
    stream::RelayStream,
};
use domain::capabilities::{Capability, SessionControl, SetupKind};
use domain::shell::GuestShell;
use domain::{DomainControl, DomainSpecification, DriveError, Fault, PROGRAMS};

const PIECE: usize = 512 * 1024;

const CHANNEL: &str = "network";

pub struct NetworkRelay {
    commands: mpsc::UnboundedSender<Command>,
    unattached_commands: Option<mpsc::UnboundedReceiver<Command>>,
    next_route: AtomicU64,
    next_connection: AtomicU64,
    open_connections: Arc<Mutex<BTreeSet<u64>>>,
    task: Option<JoinHandle<Fault>>,
}

#[derive(Serialize, Deserialize)]
pub struct NetworkRelaySave {
    next_connection: u64,
    open_connections: Vec<u64>,
}

pub struct HttpRequest {
    pub id: u64,
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

enum Command {
    Add {
        id: u64,
        route: Route,
    },
    Remove {
        id: u64,
    },
    Data {
        connection: u64,
        bytes: Vec<u8>,
    },
    Close {
        connection: u64,
    },
    Connect {
        connection: u64,
        port: u16,
        incoming: mpsc::UnboundedSender<Vec<u8>>,
    },
    Resume {
        connection: u64,
        incoming: mpsc::UnboundedSender<Vec<u8>>,
    },
}

impl NetworkRelay {
    pub fn new() -> NetworkRelay {
        let (commands, unattached_commands) = mpsc::unbounded_channel();

        NetworkRelay {
            commands,
            unattached_commands: Some(unattached_commands),
            next_route: AtomicU64::new(0),
            next_connection: AtomicU64::new(1),
            open_connections: Arc::default(),
            task: None,
        }
    }

    pub fn add(&self, route: Route) -> Routed {
        let id = self.next_route.fetch_add(1, Ordering::Relaxed);
        let _ = self.commands.send(Command::Add { id, route });

        Routed {
            id,
            commands: self.commands.clone(),
        }
    }

    pub fn connect(&self, port: u16) -> RelayStream {
        let connection = self.next_connection.fetch_add(2, Ordering::Relaxed);
        let (stream, incoming) = RelayStream::new(connection, self.commands.clone());
        let _ = self.commands.send(Command::Connect {
            connection,
            port,
            incoming,
        });

        stream
    }

    pub fn resume_stream(&self, connection: u64) -> RelayStream {
        let (stream, incoming) = RelayStream::new(connection, self.commands.clone());
        let _ = self.commands.send(Command::Resume {
            connection,
            incoming,
        });

        stream
    }

    pub fn respond(&self, id: u64, status: u16, headers: &[(&str, &str)]) {
        let mut head = format!("HTTP/1.1 {status} \r\n");
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("transfer-encoding: chunked\r\nconnection: close\r\n\r\n");
        self.write(id, head.into_bytes());
    }

    pub fn body(&self, id: u64, bytes: &[u8]) {
        for piece in bytes.chunks(PIECE) {
            let mut chunk = format!("{:x}\r\n", piece.len()).into_bytes();
            chunk.extend_from_slice(piece);
            chunk.extend_from_slice(b"\r\n");
            self.write(id, chunk);
        }
    }

    pub fn end(&self, id: u64) {
        self.write(id, b"0\r\n\r\n".to_vec());
        let _ = self.commands.send(Command::Close { connection: id });
    }

    pub(crate) async fn ended(&mut self) -> Fault {
        self.task
            .as_mut()
            .expect("The relay is attached at boot")
            .await
            .expect("The relay's task doesn't panic")
    }

    fn write(&self, connection: u64, bytes: Vec<u8>) {
        let _ = self.commands.send(Command::Data { connection, bytes });
    }
}

#[async_trait]
impl Capability for NetworkRelay {
    type State = NetworkRelaySave;

    fn setup(
        &self,
        kind: SetupKind<'_, NetworkRelaySave>,
        specification: &mut dyn DomainSpecification,
    ) -> Result<(), DriveError> {
        specification.add_channel(CHANNEL);
        if let SetupKind::Startup(drive) = kind {
            drive.write(
                &Path::new(PROGRAMS).join("network.py"),
                include_bytes!("relay.py"),
            )?;
        }

        Ok(())
    }

    fn attach(
        &mut self,
        state: Option<NetworkRelaySave>,
        domain_control: Box<dyn DomainControl>,
        _session_control: Box<dyn SessionControl>,
    ) {
        let (to_guest, from_guest) = domain_control.connect_channel(CHANNEL);
        let commanded = self
            .unattached_commands
            .take()
            .expect("The relay is attached once");
        let mut open_at_the_save = Vec::new();
        if let Some(state) = state {
            *self.next_connection.get_mut() = state.next_connection;
            open_at_the_save = state.open_connections;
        }
        self.task = Some(RelayTask::spawn(
            to_guest,
            from_guest,
            self.commands.clone(),
            commanded,
            self.open_connections.clone(),
            open_at_the_save,
        ));
    }

    /// Nothing, since the guest's channels start its program.
    async fn start(&self, _shell: &mut dyn GuestShell, _log: &str) -> Result<(), Fault> {
        Ok(())
    }

    fn save(&self) -> NetworkRelaySave {
        NetworkRelaySave {
            next_connection: self.next_connection.load(Ordering::Relaxed),
            open_connections: self
                .open_connections
                .lock()
                .unwrap()
                .iter()
                .copied()
                .collect(),
        }
    }
}

impl Drop for NetworkRelay {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
