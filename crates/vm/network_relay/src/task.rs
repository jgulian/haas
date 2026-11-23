use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
};

use rmpv::Value;
use tokio::{sync::mpsc, task::JoinHandle};

use super::{
    Command, HttpRequest, PIECE,
    head::Head,
    messages::{GuestMessage, HostMessage},
    route::{Destination, Route},
    stream::RelayStream,
};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::Fault;

const MAX_REQUEST: usize = 64 * 1024 * 1024;

pub(super) struct RelayTask {
    to_guest: CheckpointedSender<Value>,
    from_guest: CheckpointedReceiver<Value>,
    commands: mpsc::UnboundedSender<Command>,
    routes: Vec<(u64, Route)>,
    connections: HashMap<u64, Connection>,
    open_connections: Arc<Mutex<BTreeSet<u64>>>,
}

struct Connection {
    reading: Reading,
    owner: Owner,
    writable: bool,
}

enum Owner {
    Unrouted,
    Route(u64),
    Host,
}

enum Reading {
    Head(Vec<u8>),
    Ignored,
    Stream(mpsc::UnboundedSender<Vec<u8>>),
    Closed,
}

enum Decision {
    Waiting,
    Refused(u16),
    Requested(u64),
    Streaming {
        route: u64,
        incoming: mpsc::UnboundedSender<Vec<u8>>,
        connect: bool,
    },
}

impl RelayTask {
    pub(super) fn spawn(
        to_guest: CheckpointedSender<Value>,
        from_guest: CheckpointedReceiver<Value>,
        commands: mpsc::UnboundedSender<Command>,
        commanded: mpsc::UnboundedReceiver<Command>,
        open_connections: Arc<Mutex<BTreeSet<u64>>>,
        open_at_the_save: Vec<u64>,
    ) -> JoinHandle<Fault> {
        let mut task = RelayTask {
            to_guest,
            from_guest,
            commands,
            routes: Vec::new(),
            connections: HashMap::new(),
            open_connections,
        };
        for id in open_at_the_save {
            let lost = Connection {
                reading: Reading::Ignored,
                owner: Owner::Host,
                writable: true,
            };
            task.open(id, lost);
        }

        tokio::spawn(task.run(commanded))
    }

    fn open(&mut self, id: u64, connection: Connection) -> Option<Connection> {
        self.open_connections.lock().unwrap().insert(id);

        self.connections.insert(id, connection)
    }

    async fn run(mut self, mut commanded: mpsc::UnboundedReceiver<Command>) -> Fault {
        loop {
            let handled = tokio::select! {
                biased;
                Some(command) = commanded.recv() => {
                    self.command(command);
                    Ok(())
                }
                message = self.from_guest.receive() => self.guest(message),
            };
            if let Err(fault) = handled {
                return fault;
            }
        }
    }

    fn command(&mut self, command: Command) {
        match command {
            Command::Add { id, route } => self.routes.push((id, route)),
            Command::Remove { id } => {
                self.routes.retain(|(route, _)| *route != id);
                let opened: Vec<u64> = self
                    .connections
                    .iter()
                    .filter(|(_, connection)| matches!(connection.owner, Owner::Route(route) if route == id))
                    .map(|(connection, _)| *connection)
                    .collect();
                for connection in opened {
                    let reading = &mut self.connections.get_mut(&connection).unwrap().reading;
                    if matches!(reading, Reading::Stream(_)) {
                        *reading = Reading::Ignored;
                    }
                    self.close(connection);
                }
            }
            Command::Data { connection, bytes } => {
                let owned = self.connections.get(&connection).is_some_and(|connection| {
                    connection.writable && !matches!(connection.owner, Owner::Unrouted)
                });
                if owned {
                    self.send(connection, &bytes);
                }
            }
            Command::Close { connection } => {
                let owned = self
                    .connections
                    .get(&connection)
                    .is_some_and(|connection| !matches!(connection.owner, Owner::Unrouted));
                if owned {
                    self.close(connection);
                }
            }
            Command::Connect {
                connection,
                port,
                incoming,
            } => {
                let opened = Connection {
                    reading: Reading::Stream(incoming),
                    owner: Owner::Host,
                    writable: true,
                };
                self.open(connection, opened);
                self.tell_guest(&HostMessage::Open {
                    id: connection,
                    port,
                });
            }
            Command::Resume {
                connection,
                incoming,
            } => {
                let reading = &mut self
                    .connections
                    .get_mut(&connection)
                    .expect("A resumed stream's connection was open at the save")
                    .reading;
                if matches!(reading, Reading::Ignored) {
                    *reading = Reading::Stream(incoming);
                }
            }
        }
    }

    fn guest(&mut self, message: Option<Value>) -> Result<(), Fault> {
        let message = message.ok_or(Fault::Guest("network: The channel ended"))?;
        let message = GuestMessage::from_value(&message).ok_or(Fault::Guest(
            "network: A message that isn't the expected one",
        ))?;
        match message {
            GuestMessage::Open { id } => {
                if id % 2 == 1 {
                    return Err(Fault::Guest("network: A connection the host opens"));
                }
                let opened = Connection {
                    reading: Reading::Head(Vec::new()),
                    owner: Owner::Unrouted,
                    writable: true,
                };
                if self.open(id, opened).is_some() {
                    return Err(Fault::Guest("network: A connection opened twice"));
                }
            }
            GuestMessage::Data { id, data } => {
                let connection = self
                    .connections
                    .get_mut(&id)
                    .ok_or(Fault::Guest("network: Data for no connection"))?;
                match &mut connection.reading {
                    Reading::Head(received) => {
                        received.extend(data);
                        self.route(id);
                    }
                    Reading::Ignored => {}
                    Reading::Stream(incoming) => {
                        let _ = incoming.send(data);
                    }
                    Reading::Closed => {
                        return Err(Fault::Guest("network: Data after a connection closed"));
                    }
                }
            }
            GuestMessage::Close { id } => {
                let connection = self
                    .connections
                    .get_mut(&id)
                    .ok_or(Fault::Guest("network: A close for no connection"))?;
                let reading = std::mem::replace(&mut connection.reading, Reading::Closed);
                match reading {
                    Reading::Closed => {
                        return Err(Fault::Guest("network: A connection closed twice"));
                    }
                    Reading::Head(_) => self.close(id),
                    Reading::Ignored | Reading::Stream(_) => self.forget_if_done(id),
                }
            }
        }

        Ok(())
    }

    fn route(&mut self, id: u64) {
        let Reading::Head(received) = &self.connections[&id].reading else {
            unreachable!("Only a connection reading its head is routed");
        };
        match self.decide(id, received) {
            Decision::Waiting => {}
            Decision::Refused(status) => self.refuse(id, status),
            Decision::Requested(route) => {
                let connection = self.connections.get_mut(&id).unwrap();
                connection.owner = Owner::Route(route);
                connection.reading = Reading::Ignored;
            }
            Decision::Streaming {
                route,
                incoming,
                connect,
            } => {
                let connection = self.connections.get_mut(&id).unwrap();
                connection.owner = Owner::Route(route);
                connection.reading = Reading::Stream(incoming);
                if connect {
                    self.send(id, b"HTTP/1.1 200 Connection established\r\n\r\n");
                }
            }
        }
    }

    fn decide(&self, id: u64, received: &[u8]) -> Decision {
        let head = match Head::parse(received) {
            Ok(Some(head)) => head,
            Ok(None) if received.len() > MAX_REQUEST => return Decision::Refused(413),
            Ok(None) => return Decision::Waiting,
            Err(status) => return Decision::Refused(status),
        };
        let connect = head.method == "CONNECT";
        let Some((route, Route { to, .. })) = self
            .routes
            .iter()
            .find(|(_, route)| route.matches.matches(&head))
        else {
            return Decision::Refused(if connect { 403 } else { 404 });
        };
        match to {
            Destination::Requests(requests) => {
                let length = match head.content_length() {
                    Ok(length) if length > MAX_REQUEST => return Decision::Refused(413),
                    Ok(length) => length,
                    Err(status) => return Decision::Refused(status),
                };
                let Some(body) = received.get(head.length..head.length + length) else {
                    return Decision::Waiting;
                };
                let request = HttpRequest {
                    id,
                    method: head.method,
                    path: head.path,
                    headers: head.headers,
                    body: body.to_vec(),
                };
                if requests.send(request).is_err() {
                    return Decision::Refused(503);
                }

                Decision::Requested(*route)
            }
            Destination::Streams(streams) => {
                let (stream, incoming) = RelayStream::new(id, self.commands.clone());
                let first = if connect {
                    &received[head.length..]
                } else {
                    received
                };
                if !first.is_empty() {
                    incoming
                        .send(first.to_vec())
                        .expect("A new stream takes its first bytes");
                }
                if streams.send(stream).is_err() {
                    return Decision::Refused(503);
                }

                Decision::Streaming {
                    route: *route,
                    incoming,
                    connect,
                }
            }
        }
    }

    fn refuse(&mut self, id: u64, status: u16) {
        let refusal =
            format!("HTTP/1.1 {status} \r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        self.send(id, refusal.as_bytes());
        let connection = self.connections.get_mut(&id).unwrap();
        if matches!(connection.reading, Reading::Head(_)) {
            connection.reading = Reading::Ignored;
        }
        self.close(id);
    }

    fn close(&mut self, id: u64) {
        let connection = self.connections.get_mut(&id).unwrap();
        if connection.writable {
            connection.writable = false;
            self.tell_guest(&HostMessage::Close { id });
        }
        self.forget_if_done(id);
    }

    fn forget_if_done(&mut self, id: u64) {
        let connection = &self.connections[&id];
        if matches!(connection.reading, Reading::Closed) && !connection.writable {
            self.connections.remove(&id);
            self.open_connections.lock().unwrap().remove(&id);
        }
    }

    fn send(&mut self, id: u64, bytes: &[u8]) {
        for piece in bytes.chunks(PIECE) {
            self.tell_guest(&HostMessage::Data { id, data: piece });
        }
    }

    fn tell_guest(&mut self, message: &HostMessage<'_>) {
        self.to_guest.send(message.to_value());
    }
}
