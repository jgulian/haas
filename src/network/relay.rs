//! The relay: a userspace network stack that terminates the guest's TCP and DNS and carries
//! them over host sockets, as the workspace's policy admits. Start at [`run`]; [`sniff`] reads
//! a connection's name from its first bytes.
mod sniff;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, hash_map::RandomState},
    hash::{BuildHasher, Hasher},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use anyhow::ensure;
use bytes::{Buf, Bytes, BytesMut};
use smoltcp::{
    iface::{Config, Interface, SocketHandle, SocketSet},
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    socket::{tcp, udp},
    time::Instant,
    wire::{
        EthernetAddress, EthernetFrame, EthernetProtocol, IpAddress, IpCidr, IpProtocol,
        Ipv4Address, Ipv4Packet, Ipv6Address, Ipv6Packet, TcpPacket,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, ToSocketAddrs, UdpSocket},
    sync::{Notify, mpsc},
    task::{JoinHandle, JoinSet},
};

use self::sniff::Sniffed;
use super::NetworkPolicy;

const BUFFER_SIZE: usize = 64 * 1024;
const MAX_CONNECTIONS: usize = 128;
const GATEWAY: Ipv4Address = Ipv4Address::new(192, 0, 2, 1);
/// The gateway's IPv6 address, in a unique local prefix. Guests prefer IPv4 over a unique local
/// source for destinations that have both, so they use IPv6 mainly where it's the only way.
const GATEWAY_V6: Ipv6Address = Ipv6Address::new(0xfd00, 0, 0, 0, 0, 0, 0, 1);
/// The DNS port, both where the relay answers the guest and where the host's resolver listens.
pub(super) const DNS_PORT: u16 = 53;
/// DNS queries forwarded at once; the guest's resolver retries any dropped beyond this.
const MAX_DNS_QUERIES: usize = 64;
/// The largest UDP payload one frame carries in either IP version: the MTU less the IPv6 and
/// UDP headers.
const MAX_DATAGRAM: usize = 1500 - 40 - 8;
/// How long a forwarded query waits for the host's resolver.
const DNS_TIMEOUT: Duration = Duration::from_secs(5);
/// How long dialing out for a guest's connection may take, resolving its name included.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the relay waits for a connection's first bytes to name it. A guest that is still
/// silent then, as a client of a protocol whose server speaks first is, connects without a name.
const NAME_WAIT: Duration = Duration::from_secs(2);
/// The most of a connection's first bytes the relay holds while reading its name: a TLS
/// record's largest plaintext and header, rounded up.
const MAX_FIRST_BYTES: usize = 32 * 1024;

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
    source: SocketAddr,
    destination: SocketAddr,
}

impl Flow {
    /// The flow a frame opens, when it holds a valid TCP SYN over IPv4 or IPv6. IPv6 packets
    /// with extension headers before TCP are ignored.
    fn syn(frame: &[u8]) -> Option<Self> {
        let ethernet = EthernetFrame::new_checked(frame).ok()?;
        let (source, destination, payload): (IpAddress, IpAddress, &[u8]) =
            match ethernet.ethertype() {
                EthernetProtocol::Ipv4 => {
                    let ip = Ipv4Packet::new_checked(ethernet.payload()).ok()?;
                    if ip.version() != 4
                        || ip.next_header() != IpProtocol::Tcp
                        || !ip.verify_checksum()
                        || ip.more_frags()
                        || ip.frag_offset() != 0
                    {
                        return None;
                    }

                    (ip.src_addr().into(), ip.dst_addr().into(), ip.payload())
                }
                EthernetProtocol::Ipv6 => {
                    let ip = Ipv6Packet::new_checked(ethernet.payload()).ok()?;
                    if ip.version() != 6 || ip.next_header() != IpProtocol::Tcp {
                        return None;
                    }

                    (ip.src_addr().into(), ip.dst_addr().into(), ip.payload())
                }
                _ => return None,
            };

        let tcp = TcpPacket::new_checked(payload).ok()?;
        if !tcp.syn()
            || tcp.ack()
            || tcp.rst()
            || tcp.fin()
            || tcp.src_port() == 0
            || tcp.dst_port() == 0
            || !tcp.verify_checksum(&source, &destination)
        {
            return None;
        }

        Some(Self {
            source: SocketAddr::new(source.into(), tcp.src_port()),
            destination: SocketAddr::new(destination.into(), tcp.dst_port()),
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
    /// Accepts the guest's connection and dials `destination` for it. Under a `policy`, the
    /// relay first reads the connection's name, refuses it with a reset unless the policy
    /// admits it, and dials the name as the host resolves it, so the address the guest chose
    /// can't pair an admitted name with another server; a connection without a name still
    /// goes to `destination`.
    fn new(
        handle: SocketHandle,
        destination: SocketAddr,
        policy: Option<Arc<NetworkPolicy>>,
        wake: Arc<Notify>,
    ) -> Self {
        let (upstream, mut outgoing) = mpsc::channel::<Bytes>(1);
        let (incoming, downstream) = mpsc::channel(1);

        let task = tokio::spawn(async move {
            let transfer = async {
                let mut first = BytesMut::new();
                let stream = match policy {
                    None => connect(destination).await?,
                    Some(policy) => {
                        let name = read_name(&mut outgoing, &mut first, &wake).await;
                        ensure!(
                            policy.admits(name.as_deref()),
                            "The network policy refuses {}",
                            name.as_deref().unwrap_or("a connection without a name")
                        );
                        match name {
                            Some(name) => connect((name, destination.port())).await?,
                            None => connect(destination).await?,
                        }
                    }
                };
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
                    writer.write_all(&first).await?;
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

/// Dials `address` from the host.
///
/// # Errors
/// - Resolving or connecting fails, or outlives [`CONNECT_TIMEOUT`].
async fn connect(address: impl ToSocketAddrs) -> anyhow::Result<TcpStream> {
    Ok(tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(address)).await??)
}

/// Reads the guest's first bytes on a connection into `first` until they name it or show it
/// has none, and returns its name. A connection still unnamed after [`MAX_FIRST_BYTES`] or
/// [`NAME_WAIT`], or closed by the guest before naming itself, has none.
async fn read_name(
    from_guest: &mut mpsc::Receiver<Bytes>,
    first: &mut BytesMut,
    wake: &Notify,
) -> Option<String> {
    let read = async {
        while let Some(bytes) = from_guest.recv().await {
            // The relay waits for room in the channel to take more of the guest's bytes.
            wake.notify_one();
            first.extend_from_slice(&bytes);
            match Sniffed::from_first_bytes(first) {
                Sniffed::Incomplete if first.len() < MAX_FIRST_BYTES => {}
                Sniffed::Named(name) => return Some(name),
                Sniffed::Incomplete | Sniffed::Nameless => return None,
            }
        }

        None
    };

    tokio::time::timeout(NAME_WAIT, read).await.ok().flatten()
}

/// The guest's DNS server on UDP: each query to port 53, on any address, is forwarded unchanged
/// to the host's resolver from its own host socket, and the reply returns from the address the
/// guest asked.
struct Dns {
    handle: SocketHandle,
    resolver: SocketAddr,
    queries: JoinSet<()>,
    replies: mpsc::Receiver<(Bytes, udp::UdpMetadata)>,
    reply: mpsc::Sender<(Bytes, udp::UdpMetadata)>,
}

impl Dns {
    fn new(sockets: &mut SocketSet<'static>, resolver: SocketAddr) -> Self {
        let buffer = || {
            udp::PacketBuffer::new(
                vec![udp::PacketMetadata::EMPTY; MAX_DNS_QUERIES],
                vec![0; MAX_DNS_QUERIES * MAX_DATAGRAM],
            )
        };
        let mut socket = udp::Socket::new(buffer(), buffer());
        socket
            .bind(DNS_PORT)
            .expect("A new socket binds to the DNS port");
        let (reply, replies) = mpsc::channel(MAX_DNS_QUERIES);

        Self {
            handle: sockets.add(socket),
            resolver,
            queries: JoinSet::new(),
            replies,
            reply,
        }
    }

    /// Starts forwarding the queries the guest sent, while fewer than [`MAX_DNS_QUERIES`] are
    /// in flight, and sends the replies that have come back.
    fn poll(&mut self, socket: &mut udp::Socket<'_>, wake: &Arc<Notify>) {
        while self.queries.try_join_next().is_some() {}
        while self.queries.len() < MAX_DNS_QUERIES
            && let Ok((query, metadata)) = socket.recv()
        {
            let query = Bytes::copy_from_slice(query);
            let resolver = self.resolver;
            let reply = self.reply.clone();
            let wake = wake.clone();
            self.queries.spawn(async move {
                // A query the resolver doesn't answer is dropped, as on any lossy network.
                if let Ok(answer) = forward(query, resolver).await
                    && reply.send((answer, reply_metadata(metadata))).await.is_ok()
                {
                    wake.notify_one();
                }
            });
        }

        while socket.can_send()
            && let Ok((answer, metadata)) = self.replies.try_recv()
        {
            // An answer too large for one frame, or one the socket has no room for, is dropped
            // as a lossy network would. Resolvers ask for answers that fit in a frame.
            if answer.len() <= MAX_DATAGRAM {
                let _ = socket.send_slice(&answer, metadata);
            }
        }
    }
}

/// Where an answer to the query that `query` describes goes, and the address it comes from.
fn reply_metadata(query: udp::UdpMetadata) -> udp::UdpMetadata {
    let mut reply = udp::UdpMetadata::from(query.endpoint);
    reply.local_address = query.local_address;

    reply
}

/// Sends `query` to `resolver` from a new host socket and returns its answer.
///
/// # Errors
/// - The socket fails, or the resolver doesn't answer within [`DNS_TIMEOUT`].
async fn forward(query: Bytes, resolver: SocketAddr) -> anyhow::Result<Bytes> {
    let local: SocketAddr = match resolver {
        SocketAddr::V4(_) => (std::net::Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (std::net::Ipv6Addr::UNSPECIFIED, 0).into(),
    };
    let socket = UdpSocket::bind(local).await?;
    socket.connect(resolver).await?;
    socket.send(&query).await?;
    let mut answer = vec![0; u16::MAX.into()];
    let length = tokio::time::timeout(DNS_TIMEOUT, socket.recv(&mut answer)).await??;
    answer.truncate(length);

    Ok(answer.into())
}

/// Relays the guest's IPv4 and IPv6 TCP connections through host sockets, as `policy` admits
/// them, and its DNS to `resolver`, until either end of the VM's attachment is dropped. DNS to
/// port 53 on any address, over UDP or TCP, reaches `resolver` whatever the policy, so all of
/// the guest's plain DNS uses the host's resolver.
pub(super) async fn run(
    mut from_guest: mpsc::Receiver<Bytes>,
    to_guest: mpsc::Sender<Bytes>,
    resolver: SocketAddr,
    policy: Arc<NetworkPolicy>,
) {
    let mut device = FrameDevice {
        incoming: None,
        outgoing: to_guest.clone(),
    };

    let mut config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 1]).into());
    config.random_seed = RandomState::new().build_hasher().finish();

    let mut interface = Interface::new(config, &mut device, Instant::ZERO);
    interface.update_ip_addrs(|addresses| {
        addresses
            .push(IpCidr::new(GATEWAY.into(), 24))
            .expect("A new interface has room for the gateway's address");
        addresses
            .push(IpCidr::new(GATEWAY_V6.into(), 64))
            .expect("A new interface has room for the gateway's IPv6 address");
    });
    interface
        .routes_mut()
        .add_default_ipv4_route(GATEWAY)
        .expect("A new interface has room for the default route");
    interface
        .routes_mut()
        .add_default_ipv6_route(GATEWAY_V6)
        .expect("A new interface has room for the default IPv6 route");
    interface.set_any_ip(true);

    let mut sockets = SocketSet::new(vec![]);
    let mut connections: HashMap<Flow, Connection> = HashMap::new();

    let mut dns = Dns::new(&mut sockets, resolver);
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
                .listen((
                    IpAddress::from(flow.destination.ip()),
                    flow.destination.port(),
                ))
                .is_ok()
            {
                let handle = sockets.add(socket);
                let connection = if flow.destination.port() == DNS_PORT {
                    Connection::new(handle, resolver, None, wake.clone())
                } else {
                    let policy = policy.inspects().then(|| policy.clone());
                    Connection::new(handle, flow.destination, policy, wake.clone())
                };
                connections.insert(flow, connection);
            }
        }

        interface.poll_ingress_single(now, &mut device, &mut sockets);
        dns.poll(sockets.get_mut::<udp::Socket>(dns.handle), &wake);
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
            frame = from_guest.recv(), if device.incoming.is_none() => {
                let Some(frame) = frame else { return };
                device.incoming = Some(frame);
            }
            _ = to_guest.closed() => return,
            _ = wake.notified() => {},
            permit = to_guest.reserve(), if to_guest.capacity() == 0 => {
                if permit.is_err() { return }
            }
            _ = tokio::time::sleep(delay), if to_guest.capacity() > 0 => {},
        }
    }
}
