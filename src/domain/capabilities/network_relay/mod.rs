#[cfg(test)]
mod tests;

mod head;
mod messages;
mod route;
mod stream;
mod task;

use std::{
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

use async_trait::async_trait;
use tokio::{sync::mpsc, task::JoinHandle};

use self::task::RelayTask;
pub(crate) use self::{
    route::{Destination, HostPattern, Match, Route, Routed},
    stream::RelayStream,
};
use super::{Capability, SessionControl, SetupKind};
use crate::domain::{
    DomainControl, DomainSpecification, DriveError, GuestFault, PROGRAMS,
    shell::{GuestCommand, GuestShell},
};

const PIECE: usize = 512 * 1024;

const CHANNEL: &str = "network";

pub(crate) struct NetworkRelay {
    commands: mpsc::UnboundedSender<Command>,
    unattached_commands: Option<mpsc::UnboundedReceiver<Command>>,
    next_route: AtomicU64,
    next_connection: AtomicU64,
    task: Option<JoinHandle<GuestFault>>,
}

pub(crate) struct HttpRequest {
    pub(crate) id: u64,
    pub(crate) method: String,
    pub(crate) path: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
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
}

impl NetworkRelay {
    pub(super) fn new() -> NetworkRelay {
        let (commands, unattached_commands) = mpsc::unbounded_channel();

        NetworkRelay {
            commands,
            unattached_commands: Some(unattached_commands),
            next_route: AtomicU64::new(0),
            next_connection: AtomicU64::new(1),
            task: None,
        }
    }

    pub(crate) fn add(&self, route: Route) -> Routed {
        let id = self.next_route.fetch_add(1, Ordering::Relaxed);
        let _ = self.commands.send(Command::Add { id, route });

        Routed {
            id,
            commands: self.commands.clone(),
        }
    }

    pub(crate) fn connect(&self, port: u16) -> RelayStream {
        let connection = self.next_connection.fetch_add(2, Ordering::Relaxed);
        let (stream, incoming) = RelayStream::new(connection, self.commands.clone());
        let _ = self.commands.send(Command::Connect {
            connection,
            port,
            incoming,
        });

        stream
    }

    pub(crate) fn respond(&self, id: u64, status: u16, headers: &[(&str, &str)]) {
        let mut head = format!("HTTP/1.1 {status} \r\n");
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("transfer-encoding: chunked\r\nconnection: close\r\n\r\n");
        self.write(id, head.into_bytes());
    }

    pub(crate) fn body(&self, id: u64, bytes: &[u8]) {
        for piece in bytes.chunks(PIECE) {
            let mut chunk = format!("{:x}\r\n", piece.len()).into_bytes();
            chunk.extend_from_slice(piece);
            chunk.extend_from_slice(b"\r\n");
            self.write(id, chunk);
        }
    }

    pub(crate) fn end(&self, id: u64) {
        self.write(id, b"0\r\n\r\n".to_vec());
        let _ = self.commands.send(Command::Close { connection: id });
    }

    pub(super) async fn ended(&mut self) -> GuestFault {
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
    type State = ();

    fn setup(
        &self,
        kind: SetupKind<'_, ()>,
        specification: &mut dyn DomainSpecification,
    ) -> Result<(), DriveError> {
        specification.add_channel(CHANNEL);
        if let SetupKind::Startup(drive) = kind {
            drive.write(
                &Path::new(PROGRAMS).join("relay.py"),
                include_bytes!("relay.py"),
            )?;
        }

        Ok(())
    }

    fn attach(
        &mut self,
        _state: Option<()>,
        domain_control: Box<dyn DomainControl>,
        _session_control: Box<dyn SessionControl>,
    ) {
        let (to_guest, from_guest) = domain_control.connect_channel(CHANNEL);
        let commanded = self
            .unattached_commands
            .take()
            .expect("The relay is attached once");
        self.task = Some(RelayTask::spawn(
            to_guest,
            from_guest,
            self.commands.clone(),
            commanded,
        ));
    }

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault> {
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/relay.py" </dev/null >"$1" 2>&1"#,
            PROGRAMS,
            log,
        ]);

        shell.run(&start).await?.succeeded(&start)?;

        Ok(())
    }

    fn save(&self) {}
}

impl Drop for NetworkRelay {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
