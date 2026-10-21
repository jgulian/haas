//! The relay: a userspace network stack that terminates the guest's TCP and DNS and carries
//! them over host sockets, as the workspace's policy admits, never to an address on the host's
//! side. Start at [`run`]; [`connect`] decides which addresses it dials; [`sniff`] reads a
//! connection's name from its first bytes.
mod sniff;
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeSet, HashMap, hash_map::RandomState},
    hash::{BuildHasher, Hasher},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, ensure};
use bytes::{Buf, Bytes, BytesMut};
use smoltcp::{
    iface::{Config, Interface, SocketHandle, SocketSet},
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    socket::{tcp, udp},
    time::Instant,
    wire::{
        EthernetAddress, EthernetFrame, EthernetProtocol, IpAddress, IpCidr, IpProtocol,
        Ipv4Packet, Ipv6Packet, TcpPacket,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpStream, ToSocketAddrs, UdpSocket, lookup_host,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{Notify, mpsc},
    task::{JoinHandle, JoinSet},
};

use self::sniff::Sniffed;
use super::{
    GATEWAY, GATEWAY_V6, GUEST, NetworkPolicy, PREFIX, PREFIX_V6,
    relay_handle::{Caller, Inbound, RelayEnds, Routed, TunnelStream},
};

const BUFFER_SIZE: usize = 64 * 1024;
const MAX_CONNECTIONS: usize = 128;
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
/// The first of the ports the relay opens connections into the guest from, which run to the
/// last port.
const FIRST_LOCAL_PORT: u16 = 49152;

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
    /// Accepts the guest's connection, or opens one to it, and carries it to `peer`. A
    /// connection the peer can't take, or that fails, resets the guest.
    fn new(handle: SocketHandle, peer: Peer, wake: Arc<Notify>) -> Self {
        let (upstream, mut outgoing) = mpsc::channel::<Bytes>(1);
        let (incoming, downstream) = mpsc::channel(1);

        let task = tokio::spawn(async move {
            let transfer = async {
                let mut first = BytesMut::new();
                let (mut reader, mut writer) = peer.open(&mut outgoing, &mut first, &wake).await?;

                let read = async {
                    let mut buffer = vec![0; BUFFER_SIZE];

                    loop {
                        let message = match reader.read(&mut buffer).await? {
                            Some(bytes) => Incoming::Data(bytes),
                            None => Incoming::Eof,
                        };
                        let ended = matches!(message, Incoming::Eof);

                        incoming.send(message).await?;
                        wake.notify_one();

                        if ended {
                            return Ok::<_, anyhow::Error>(());
                        }
                    }
                };

                let write = async {
                    if !first.is_empty() {
                        writer.write(first.freeze()).await?;
                    }
                    while let Some(bytes) = outgoing.recv().await {
                        wake.notify_one();
                        writer.write(bytes).await?;
                    }

                    writer.finish().await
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
            && !matches!(
                socket.state(),
                tcp::State::SynReceived | tcp::State::SynSent | tcp::State::Closed
            )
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

/// Where a connection's other end is.
enum Peer {
    /// A host socket dialed to `destination`, as [`connect`] admits it. Under a `policy`, the
    /// relay first reads the connection's name, refuses it unless the policy admits it, and
    /// dials the name as the host resolves it, so the address the guest chose can't pair an
    /// admitted name with another server; a connection without a name still goes to
    /// `destination`.
    Host {
        destination: SocketAddr,
        policy: Option<Arc<NetworkPolicy>>,
    },
    /// A host socket dialed to the host's resolver, for TCP DNS. The resolver is often on the
    /// host's loopback, which [`connect`] refuses for every other connection.
    Resolver(SocketAddr),
    /// The workspace's caller, for a connection the guest opened to a routed address. Without
    /// a caller the connection is refused.
    Caller {
        caller: Option<Caller>,
        source: SocketAddr,
        destination: SocketAddr,
    },
    /// A stream the host opened, for a connection the relay opens into the guest.
    Stream(TunnelStream),
}

/// The half of a [`Peer`] the relay reads from.
enum PeerReader {
    Host(OwnedReadHalf),
    Stream(mpsc::Receiver<Bytes>),
}

/// The half of a [`Peer`] the relay writes to.
enum PeerWriter {
    Host(OwnedWriteHalf),
    Stream(mpsc::Sender<Bytes>),
}

impl Peer {
    /// Opens the other end, reading the guest's first bytes into `first` when a policy needs
    /// the connection's name.
    ///
    /// # Errors
    /// - The policy refuses the connection, [`connect`] refuses its address, dialing fails, or
    ///   no caller takes it.
    async fn open(
        self,
        from_guest: &mut mpsc::Receiver<Bytes>,
        first: &mut BytesMut,
        wake: &Notify,
    ) -> anyhow::Result<(PeerReader, PeerWriter)> {
        let stream = match self {
            Peer::Host {
                destination,
                policy: None,
            } => connect(destination).await?,
            Peer::Host {
                destination,
                policy: Some(policy),
            } => {
                let name = read_name(from_guest, first, wake).await;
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
            Peer::Resolver(resolver) => {
                tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(resolver)).await??
            }
            Peer::Caller {
                caller,
                source,
                destination,
            } => {
                let (relay, caller_end) = TunnelStream::pair();
                caller
                    .context("No caller answers routed addresses")?
                    .send(Routed {
                        source,
                        destination,
                        stream: caller_end,
                    })
                    .await
                    .ok()
                    .context("The caller stopped answering routed addresses")?;

                return Ok((
                    PeerReader::Stream(relay.receiver),
                    PeerWriter::Stream(relay.sender),
                ));
            }
            Peer::Stream(stream) => {
                return Ok((
                    PeerReader::Stream(stream.receiver),
                    PeerWriter::Stream(stream.sender),
                ));
            }
        };
        let (reader, writer) = stream.into_split();

        Ok((PeerReader::Host(reader), PeerWriter::Host(writer)))
    }
}

impl PeerReader {
    /// The next bytes, using `buffer` for a host socket, or `None` at the end of the stream.
    ///
    /// # Errors
    /// - The socket fails, or the stream's other end resets it.
    async fn read(&mut self, buffer: &mut [u8]) -> anyhow::Result<Option<Bytes>> {
        match self {
            PeerReader::Host(reader) => {
                let length = reader.read(buffer).await?;

                Ok((length > 0).then(|| Bytes::copy_from_slice(&buffer[..length])))
            }
            PeerReader::Stream(receiver) => {
                let bytes = receiver.recv().await.context("The stream was reset")?;

                Ok((!bytes.is_empty()).then_some(bytes))
            }
        }
    }
}

impl PeerWriter {
    /// Sends `bytes`, which are never empty.
    ///
    /// # Errors
    /// - The socket fails, or the stream's other end resets it.
    async fn write(&mut self, bytes: Bytes) -> anyhow::Result<()> {
        match self {
            PeerWriter::Host(writer) => writer.write_all(&bytes).await?,
            PeerWriter::Stream(sender) => sender
                .send(bytes)
                .await
                .ok()
                .context("The stream was reset")?,
        }

        Ok(())
    }

    /// Ends this direction of the stream.
    ///
    /// # Errors
    /// - The socket fails, or the stream's other end resets it.
    async fn finish(&mut self) -> anyhow::Result<()> {
        match self {
            PeerWriter::Host(writer) => writer.shutdown().await?,
            PeerWriter::Stream(sender) => sender
                .send(Bytes::new())
                .await
                .ok()
                .context("The stream was reset")?,
        }

        Ok(())
    }
}

/// Dials `address` from the host, as the host resolves it, at the addresses [`beyond_host`]
/// admits, given the host's [`source_toward`] each. Checking the
/// resolved addresses, not the name or the address the guest chose, keeps a name that
/// resolves to the host from reaching it.
///
/// # Errors
/// - Resolving or connecting fails, every address it resolves to is on the host's side, or it
///   outlives [`CONNECT_TIMEOUT`].
async fn connect(address: impl ToSocketAddrs) -> anyhow::Result<TcpStream> {
    tokio::time::timeout(CONNECT_TIMEOUT, async {
        let beyond: Vec<SocketAddr> = lookup_host(address)
            .await?
            .filter(|candidate| beyond_host(*candidate, source_toward(*candidate)))
            .collect();
        ensure!(
            !beyond.is_empty(),
            "The relay refuses to dial addresses on the host's side"
        );

        Ok(TcpStream::connect(beyond.as_slice()).await?)
    })
    .await?
}

/// Whether `ip` is on the host's side by its kind: a loopback or unspecified address, which
/// reach the host itself, or a link-local, private, shared or broadcast one, which reach the
/// networks around it. An IPv4 address mapped into IPv6 counts as itself.
fn on_host_networks(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_link_local()
                || ip.is_private()
                || ip.is_broadcast()
                || shared(ip)
        }
        IpAddr::V6(ip) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_unicast_link_local()
                || ip.is_unique_local()
        }
    }
}

/// Whether `ip` is in the shared address space, `100.64.0.0/10`, which carrier and VPN
/// networks use.
fn shared(ip: Ipv4Addr) -> bool {
    let [first, second, ..] = ip.octets();

    first == 100 && second & 0b1100_0000 == 0b0100_0000
}

/// Whether `address` is beyond the host's side, given `source`, the host's own address for a
/// socket aimed at it: not on the host's networks by its kind, routed (`source` is known), and
/// not one of the host's own addresses (the host would answer from `address` itself).
fn beyond_host(address: SocketAddr, source: Option<IpAddr>) -> bool {
    !on_host_networks(address.ip()) && source.is_some_and(|source| source != address.ip())
}

/// The host's own address for a socket aimed at `address`, or `None` when the host has no
/// route to it. Aiming a UDP socket sends nothing, and it follows the host's interfaces as they
/// come and go.
fn source_toward(address: SocketAddr) -> Option<IpAddr> {
    let unspecified: IpAddr = match address {
        SocketAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
        SocketAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
    };
    let probe = std::net::UdpSocket::bind((unspecified, 0)).ok()?;
    probe.connect(address).ok()?;

    Some(probe.local_addr().ok()?.ip())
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

/// The next port, from `next`, that no connection into the guest uses.
fn local_port(next: &mut u16, connections: &HashMap<Flow, Connection>) -> u16 {
    loop {
        let port = *next;
        *next = port.checked_add(1).unwrap_or(FIRST_LOCAL_PORT);
        let used = connections.keys().any(|flow| {
            flow.source.port() == port && flow.source.ip() == std::net::IpAddr::from(GATEWAY)
        });
        if !used {
            return port;
        }
    }
}

/// Opens `flow`, from the gateway to a port on the guest, for `inbound`'s stream.
fn open_inbound(
    interface: &mut Interface,
    sockets: &mut SocketSet<'static>,
    flow: Flow,
    inbound: Inbound,
    wake: &Arc<Notify>,
) -> Connection {
    let mut socket = tcp::Socket::new(
        tcp::SocketBuffer::new(vec![0; BUFFER_SIZE]),
        tcp::SocketBuffer::new(vec![0; BUFFER_SIZE]),
    );
    socket
        .connect(
            interface.context(),
            (
                IpAddress::from(flow.destination.ip()),
                flow.destination.port(),
            ),
            (IpAddress::from(flow.source.ip()), flow.source.port()),
        )
        .expect("A new socket connects from a nonzero local port to a nonzero guest port");
    let handle = sockets.add(socket);

    Connection::new(handle, Peer::Stream(inbound.stream), wake.clone())
}

/// Relays the guest's IPv4 and IPv6 TCP connections through host sockets, as `policy` admits
/// them and never to an address on the host's side (see [`connect`]), and its DNS to
/// `resolver`, until either end of the VM's attachment is dropped. DNS to
/// port 53 on any address, over UDP or TCP, reaches `resolver` whatever the policy, so all of
/// the guest's plain DNS uses the host's resolver. A connection to one of `routes` goes to the
/// caller `ends` names when it's opened, whatever the policy, and the connections `ends`
/// receives are opened into the guest, from the gateway's address.
pub(super) async fn run(
    mut from_guest: mpsc::Receiver<Bytes>,
    to_guest: mpsc::Sender<Bytes>,
    resolver: SocketAddr,
    policy: Arc<NetworkPolicy>,
    routes: BTreeSet<SocketAddr>,
    mut ends: RelayEnds,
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
            .push(IpCidr::new(GATEWAY.into(), PREFIX))
            .expect("A new interface has room for the gateway's address");
        addresses
            .push(IpCidr::new(GATEWAY_V6.into(), PREFIX_V6))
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
    let mut next_local_port = FIRST_LOCAL_PORT;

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
                let peer = if flow.destination.port() == DNS_PORT {
                    Peer::Resolver(resolver)
                } else if routes.contains(&flow.destination) {
                    Peer::Caller {
                        caller: ends.caller(),
                        source: flow.source,
                        destination: flow.destination,
                    }
                } else {
                    Peer::Host {
                        destination: flow.destination,
                        policy: policy.inspects().then(|| policy.clone()),
                    }
                };
                connections.insert(flow, Connection::new(handle, peer, wake.clone()));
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
            Some(inbound) = ends.inbound.recv() => {
                if connections.len() < MAX_CONNECTIONS {
                    let local = local_port(&mut next_local_port, &connections);
                    let flow = Flow {
                        source: SocketAddr::new(GATEWAY.into(), local),
                        destination: SocketAddr::new(GUEST.into(), inbound.port.get()),
                    };
                    let connection = open_inbound(&mut interface, &mut sockets, flow, inbound, &wake);
                    connections.insert(flow, connection);
                }
            }
            _ = wake.notified() => {},
            permit = to_guest.reserve(), if to_guest.capacity() == 0 => {
                if permit.is_err() { return }
            }
            _ = tokio::time::sleep(delay), if to_guest.capacity() > 0 => {},
        }
    }
}
