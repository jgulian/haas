use std::{collections::HashMap, hash::BuildHasher, net::SocketAddrV4, sync::Arc, time::Duration};

use anyhow::Result;
use bytes::{Buf, Bytes};
use smoltcp::{
    iface::{Config, Interface, SocketHandle, SocketSet},
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    socket::tcp,
    time::Instant,
    wire::{
        EthernetAddress, EthernetFrame, EthernetProtocol, IpAddress, IpCidr, IpProtocol,
        Ipv4Address, Ipv4Packet, TcpPacket,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{Notify, mpsc},
    task::JoinHandle,
};

use super::NetworkSession;

const BUFFER_SIZE: usize = 64 * 1024;
const MAX_CONNECTIONS: usize = 128;
const GATEWAY: Ipv4Address = Ipv4Address::new(192, 0, 2, 1);

struct FrameDevice {
    incoming: Option<Bytes>,
    outgoing: mpsc::Sender<Bytes>,
}

impl Device for FrameDevice {
    type RxToken<'a> = Frame;
    type TxToken<'a> = Transmit;

    fn receive(&mut self, _: Instant) -> Option<(Frame, Transmit)> {
        let permit = self.outgoing.clone().try_reserve_owned().ok()?;

        Some((Frame(self.incoming.take()?), Transmit(permit)))
    }

    fn transmit(&mut self, _: Instant) -> Option<Transmit> {
        self.outgoing.clone().try_reserve_owned().ok().map(Transmit)
    }

    fn capabilities(&self) -> DeviceCapabilities {
        let mut capabilities = DeviceCapabilities::default();
        capabilities.medium = Medium::Ethernet;
        capabilities.max_transmission_unit = 1514;

        capabilities
    }
}

struct Frame(Bytes);

impl RxToken for Frame {
    fn consume<R, F>(self, f: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        f(&self.0)
    }
}

struct Transmit(mpsc::OwnedPermit<Bytes>);

impl TxToken for Transmit {
    fn consume<R, F>(self, len: usize, f: F) -> R
    where
        F: FnOnce(&mut [u8]) -> R,
    {
        let mut bytes = vec![0; len];
        let result = f(&mut bytes);
        self.0.send(bytes.into());

        result
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct Flow {
    source: SocketAddrV4,
    destination: SocketAddrV4,
}

impl Flow {
    fn syn(frame: &[u8]) -> Option<Self> {
        let ethernet = EthernetFrame::new_checked(frame).ok()?;
        if ethernet.ethertype() != EthernetProtocol::Ipv4 {
            return None;
        }

        let ip = Ipv4Packet::new_checked(ethernet.payload()).ok()?;
        if ip.version() != 4
            || ip.next_header() != IpProtocol::Tcp
            || !ip.verify_checksum()
            || ip.more_frags()
            || ip.frag_offset() != 0
        {
            return None;
        }

        let tcp = TcpPacket::new_checked(ip.payload()).ok()?;
        if !tcp.syn()
            || tcp.ack()
            || tcp.rst()
            || tcp.fin()
            || tcp.src_port() == 0
            || tcp.dst_port() == 0
            || !tcp.verify_checksum(
                &IpAddress::Ipv4(ip.src_addr()),
                &IpAddress::Ipv4(ip.dst_addr()),
            )
        {
            return None;
        }

        Some(Self {
            source: SocketAddrV4::new(ip.src_addr(), tcp.src_port()),
            destination: SocketAddrV4::new(ip.dst_addr(), tcp.dst_port()),
        })
    }
}

enum Incoming {
    Data(Bytes),
    Eof,
    Failed,
}

struct Connection {
    handle: SocketHandle,
    upstream: Option<mpsc::Sender<Bytes>>,
    downstream: mpsc::Receiver<Incoming>,
    pending: Bytes,
    task: JoinHandle<()>,
}

impl Connection {
    fn new(handle: SocketHandle, destination: SocketAddrV4, wake: Arc<Notify>) -> Self {
        let (upstream, mut outgoing) = mpsc::channel::<Bytes>(1);
        let (incoming, downstream) = mpsc::channel(1);

        let task = tokio::spawn(async move {
            let transfer = async {
                let stream =
                    tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(destination))
                        .await??;
                let (mut reader, mut writer) = stream.into_split();

                let read = async {
                    let mut buffer = vec![0; BUFFER_SIZE];

                    loop {
                        let length = reader.read(&mut buffer).await?;
                        let message = if length == 0 {
                            Incoming::Eof
                        } else {
                            Incoming::Data(Bytes::copy_from_slice(&buffer[..length]))
                        };

                        incoming.send(message).await?;
                        wake.notify_one();

                        if length == 0 {
                            return Ok::<_, anyhow::Error>(());
                        }
                    }
                };

                let write = async {
                    while let Some(bytes) = outgoing.recv().await {
                        wake.notify_one();
                        writer.write_all(&bytes).await?;
                    }

                    writer.shutdown().await?;

                    Ok::<_, anyhow::Error>(())
                };

                tokio::try_join!(read, write)?;

                Ok::<_, anyhow::Error>(())
            };

            if transfer.await.is_err() {
                let _ = incoming.send(Incoming::Failed).await;
                wake.notify_one();
            }
        });

        Self {
            handle,
            upstream: Some(upstream),
            downstream,
            pending: Bytes::new(),
            task,
        }
    }

    fn poll(&mut self, socket: &mut tcp::Socket<'_>) {
        // Reserve space before consuming guest bytes so backpressure reaches TCP.
        if socket.can_recv() {
            if let Some(sender) = &self.upstream {
                match sender.try_reserve() {
                    Ok(permit) => {
                        match socket.recv(|bytes| (bytes.len(), Bytes::copy_from_slice(bytes))) {
                            Ok(bytes) => permit.send(bytes),
                            Err(_) => socket.abort(),
                        }
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => socket.abort(),
                    Err(mpsc::error::TrySendError::Full(_)) => {}
                }
            }
        } else if !socket.may_recv()
            && !socket.is_listening()
            && socket.state() != tcp::State::SynReceived
        {
            self.upstream.take();
        }

        if self.pending.is_empty() {
            match self.downstream.try_recv() {
                Ok(Incoming::Data(bytes)) => self.pending = bytes,
                Ok(Incoming::Eof) => socket.close(),
                Ok(Incoming::Failed) => socket.abort(),
                Err(_) => {}
            }
        }

        if !self.pending.is_empty()
            && socket.can_send()
            && let Ok(length) = socket.send_slice(&self.pending)
        {
            self.pending.advance(length);
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) async fn run(mut session: NetworkSession) -> Result<()> {
    let mut device = FrameDevice {
        incoming: None,
        outgoing: session.inbound.clone(),
    };

    let mut config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 1]).into());
    config.random_seed = std::collections::hash_map::RandomState::new().hash_one(session.id);

    let mut interface = Interface::new(config, &mut device, Instant::ZERO);
    let mut address_added = false;
    interface.update_ip_addrs(|addresses| {
        address_added = addresses.push(IpCidr::new(GATEWAY.into(), 24)).is_ok();
    });
    anyhow::ensure!(
        address_added,
        "Network interface address capacity exhausted"
    );

    interface.routes_mut().add_default_ipv4_route(GATEWAY)?;
    interface.set_any_ip(true);

    let mut sockets = SocketSet::new(vec![]);
    let mut connections: HashMap<Flow, Connection> = HashMap::new();

    let wake = Arc::new(Notify::new());
    let started = std::time::Instant::now();

    loop {
        let elapsed = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
        let now = Instant::from_millis(elapsed);

        if let Some(flow) = device.incoming.as_deref().and_then(Flow::syn)
            && !connections.contains_key(&flow)
            && connections.len() < MAX_CONNECTIONS
        {
            let mut socket = tcp::Socket::new(
                tcp::SocketBuffer::new(vec![0; BUFFER_SIZE]),
                tcp::SocketBuffer::new(vec![0; BUFFER_SIZE]),
            );

            if socket
                .listen((*flow.destination.ip(), flow.destination.port()))
                .is_ok()
            {
                let handle = sockets.add(socket);
                connections.insert(
                    flow,
                    Connection::new(handle, flow.destination, wake.clone()),
                );
            }
        }

        interface.poll_ingress_single(now, &mut device, &mut sockets);
        for connection in connections.values_mut() {
            connection.poll(sockets.get_mut::<tcp::Socket>(connection.handle));
        }

        interface.poll_maintenance(now);
        interface.poll_egress(now, &mut device, &mut sockets);

        connections.retain(|_, connection| {
            // Keep aborted sockets until their reset can leave the bounded frame queue.
            if sockets.get::<tcp::Socket>(connection.handle).state() == tcp::State::Closed
                && device.outgoing.capacity() > 0
            {
                sockets.remove(connection.handle);
                false
            } else {
                true
            }
        });

        let delay = interface
            .poll_delay(now, &sockets)
            .map(|delay| Duration::from_micros(delay.total_micros()))
            .unwrap_or(Duration::from_secs(60));

        tokio::select! {
            frame = session.outbound.recv(), if device.incoming.is_none() => {
                let Some(frame) = frame else { return Ok(()); };
                device.incoming = Some(frame);
            }
            _ = session.inbound.closed() => return Ok(()),
            _ = wake.notified() => {},
            permit = session.inbound.reserve(), if session.inbound.capacity() == 0 => {
                if permit.is_err() { return Ok(()); }
            }
            _ = tokio::time::sleep(delay), if session.inbound.capacity() > 0 => {},
        }
    }
}

#[cfg(test)]
#[path = "../../tests/autogen/network_relay.rs"]
mod tests;
