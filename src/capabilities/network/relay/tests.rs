use super::*;
use crate::capabilities::network::{CHANNEL_CAPACITY, GUEST_V6, NetworkAttachment, Relay};
use anyhow::Result;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4};
use std::num::NonZeroU16;
use tokio::net::{TcpListener, UdpSocket};

/// A resolver for tests that never use DNS.
const NO_RESOLVER: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9));

struct Guest {
    device: FrameDevice,
    inbound: mpsc::Receiver<Bytes>,
    interface: Interface,
    sockets: SocketSet<'static>,
    started: std::time::Instant,
}

impl Guest {
    fn new(attachment: NetworkAttachment) -> Self {
        let mut device = FrameDevice {
            incoming: None,
            outgoing: attachment.outbound,
        };
        let mut config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into());
        config.random_seed = 42;
        let mut interface = Interface::new(config, &mut device, Instant::ZERO);
        interface.update_ip_addrs(|addresses| {
            addresses.push(IpCidr::new(GUEST.into(), PREFIX)).unwrap();
            addresses
                .push(IpCidr::new(GUEST_V6.into(), PREFIX_V6))
                .unwrap();
        });
        interface
            .routes_mut()
            .add_default_ipv4_route(GATEWAY)
            .unwrap();
        interface
            .routes_mut()
            .add_default_ipv6_route(GATEWAY_V6)
            .unwrap();
        Self {
            device,
            inbound: attachment.inbound,
            interface,
            sockets: SocketSet::new(vec![]),
            started: std::time::Instant::now(),
        }
    }

    fn connect(&mut self, destination: impl Into<SocketAddr>, port: u16) -> SocketHandle {
        let destination = destination.into();
        let mut socket = tcp::Socket::new(
            tcp::SocketBuffer::new(vec![0; 4096]),
            tcp::SocketBuffer::new(vec![0; 4096]),
        );
        socket
            .connect(
                self.interface.context(),
                (IpAddress::from(destination.ip()), destination.port()),
                port,
            )
            .unwrap();
        self.sockets.add(socket)
    }

    fn listen(&mut self, port: u16) -> SocketHandle {
        let mut socket = tcp::Socket::new(
            tcp::SocketBuffer::new(vec![0; 4096]),
            tcp::SocketBuffer::new(vec![0; 4096]),
        );
        socket.listen(port).unwrap();
        self.sockets.add(socket)
    }

    fn socket(&mut self, handle: SocketHandle) -> &mut tcp::Socket<'static> {
        self.sockets.get_mut(handle)
    }

    fn bind_udp(&mut self, port: u16) -> SocketHandle {
        let buffer = || udp::PacketBuffer::new(vec![udp::PacketMetadata::EMPTY; 4], vec![0; 4096]);
        let mut socket = udp::Socket::new(buffer(), buffer());
        socket.bind(port).unwrap();
        self.sockets.add(socket)
    }

    fn udp(&mut self, handle: SocketHandle) -> &mut udp::Socket<'static> {
        self.sockets.get_mut(handle)
    }

    async fn tick(&mut self) {
        let now = Instant::from_millis(self.started.elapsed().as_millis() as i64);
        for _ in 0..64 {
            let Ok(frame) = self.inbound.try_recv() else {
                break;
            };
            self.device.incoming = Some(frame);
            self.interface
                .poll_ingress_single(now, &mut self.device, &mut self.sockets);
        }
        self.interface.poll_maintenance(now);
        self.interface
            .poll_egress(now, &mut self.device, &mut self.sockets);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

fn setup(resolver: SocketAddr) -> (Guest, JoinHandle<()>) {
    setup_with(resolver, NetworkPolicy::default())
}

fn setup_with(resolver: SocketAddr, policy: NetworkPolicy) -> (Guest, JoinHandle<()>) {
    let (guest, relay, _) = setup_routed(resolver, policy, &[]);
    (guest, relay)
}

fn setup_routed(
    resolver: SocketAddr,
    policy: NetworkPolicy,
    routes: &[SocketAddr],
) -> (Guest, JoinHandle<()>, Relay) {
    let handle = Relay::default();
    let (guest, relay) = setup_bound(resolver, policy, routes, &handle);
    (guest, relay, handle)
}

fn setup_bound(
    resolver: SocketAddr,
    policy: NetworkPolicy,
    routes: &[SocketAddr],
    handle: &Relay,
) -> (Guest, JoinHandle<()>) {
    let (outbound, from_guest) = mpsc::channel(CHANNEL_CAPACITY);
    let (to_guest, inbound) = mpsc::channel(CHANNEL_CAPACITY);
    let relay = tokio::spawn(run(
        from_guest,
        to_guest,
        resolver,
        Arc::new(policy),
        routes.iter().copied().collect(),
        handle.ends(),
    ));
    (Guest::new(NetworkAttachment { outbound, inbound }), relay)
}

#[tokio::test]
async fn concurrent_streams_backpressure_and_guest_half_close() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let std::net::SocketAddr::V4(destination) = listener.local_addr()? else {
            unreachable!()
        };
        let server = tokio::spawn(async move {
            let mut tasks = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await?;
                tasks.push(tokio::spawn(async move {
                    let mut request = Vec::new();
                    stream.read_to_end(&mut request).await?;
                    stream.write_all(&request).await?;
                    stream.shutdown().await?;
                    Ok::<_, anyhow::Error>(())
                }));
            }
            for task in tasks {
                task.await??;
            }
            Ok::<_, anyhow::Error>(())
        });
        let (mut guest, relay) = setup(NO_RESOLVER);
        let handles = [
            guest.connect(destination, 40001),
            guest.connect(destination, 40002),
        ];
        let payloads = [vec![0x41; 256 * 1024], vec![0x62; 192 * 1024]];
        let mut sent = [0, 0];
        let mut received = [Vec::new(), Vec::new()];
        let mut closed = [false, false];
        let delay_reads_until = std::time::Instant::now() + Duration::from_millis(250);
        loop {
            guest.tick().await;
            for i in 0..2 {
                let socket = guest.socket(handles[i]);
                if socket.can_send() && sent[i] < payloads[i].len() {
                    sent[i] += socket.send_slice(&payloads[i][sent[i]..])?;
                }
                if sent[i] == payloads[i].len() && !closed[i] {
                    socket.close();
                    closed[i] = true;
                }
                if std::time::Instant::now() >= delay_reads_until && socket.can_recv() {
                    socket.recv(|data| {
                        received[i].extend_from_slice(data);
                        (data.len(), ())
                    })?;
                }
            }
            if (0..2).all(|i| closed[i] && !guest.socket(handles[i]).may_recv()) {
                break;
            }
        }
        assert_eq!(received, payloads);
        server.await??;
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn upstream_refusal_resets_guest() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let std::net::SocketAddr::V4(destination) = listener.local_addr()? else {
            unreachable!()
        };
        drop(listener);
        let (mut guest, relay) = setup(NO_RESOLVER);
        let handle = guest.connect(destination, 40003);
        while guest.socket(handle).state() != tcp::State::Closed {
            guest.tick().await;
        }
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn dropping_the_attachment_closes_upstream() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let std::net::SocketAddr::V4(destination) = listener.local_addr()? else {
            unreachable!()
        };
        let (mut guest, relay) = setup(NO_RESOLVER);
        let handle = guest.connect(destination, 40004);
        while guest.socket(handle).state() != tcp::State::Established {
            guest.tick().await;
        }
        let (mut stream, _) = listener.accept().await?;
        drop(guest);
        relay.await?;
        assert_eq!(stream.read(&mut [0; 1]).await?, 0);
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn duplicate_syn_and_upstream_half_close() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let std::net::SocketAddr::V4(destination) = listener.local_addr()? else {
            unreachable!()
        };
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            stream.write_all(b"hello").await?;
            stream.shutdown().await?;
            let mut response = Vec::new();
            stream.read_to_end(&mut response).await?;
            assert_eq!(response, b"goodbye");
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
            Ok::<_, anyhow::Error>(())
        });
        let (mut guest, relay) = setup(NO_RESOLVER);
        let (sender, mut receiver) = mpsc::channel::<Bytes>(64);
        let outgoing = std::mem::replace(&mut guest.device.outgoing, sender);
        let duplicate = tokio::spawn(async move {
            while let Some(frame) = receiver.recv().await {
                if Flow::syn(&frame).is_some() {
                    outgoing.send(frame.clone()).await.unwrap();
                }
                outgoing.send(frame).await.unwrap();
            }
        });
        let handle = guest.connect(destination, 40005);
        let mut received = Vec::new();
        loop {
            guest.tick().await;
            let socket = guest.socket(handle);
            if socket.can_recv() {
                socket.recv(|bytes| {
                    received.extend_from_slice(bytes);
                    (bytes.len(), ())
                })?;
            }
            if socket.state() == tcp::State::CloseWait {
                break;
            }
        }
        assert_eq!(received, b"hello");
        guest.socket(handle).send_slice(b"goodbye")?;
        guest.socket(handle).close();
        while !server.is_finished() {
            guest.tick().await;
        }
        server.await??;
        drop(guest);
        relay.await?;
        duplicate.abort();
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

/// DNS destinations a guest may use: the gateway and an outside server, in each IP version.
fn dns_destinations() -> [SocketAddr; 4] {
    [
        SocketAddrV4::new(GATEWAY, DNS_PORT).into(),
        SocketAddr::new(GATEWAY_V6.into(), DNS_PORT),
        SocketAddrV4::new([198, 51, 100, 1].into(), DNS_PORT).into(),
        SocketAddr::new("2001:db8::1".parse::<Ipv6Addr>().unwrap().into(), DNS_PORT),
    ]
}

#[tokio::test]
async fn udp_dns_to_any_address_reaches_the_resolver_and_answers_from_that_address() -> Result<()> {
    for destination in dns_destinations() {
        udp_dns_reaches_the_resolver(destination).await?;
    }

    Ok(())
}

async fn udp_dns_reaches_the_resolver(destination: SocketAddr) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let resolver = UdpSocket::bind("127.0.0.1:0").await?;
        let address = resolver.local_addr()?;
        let server = tokio::spawn(async move {
            let mut query = [0; 64];
            let (length, client) = resolver.recv_from(&mut query).await?;
            assert_eq!(&query[..length], b"query");
            resolver.send_to(b"answer", client).await?;
            Ok::<_, anyhow::Error>(())
        });
        let (mut guest, relay) = setup(address);
        let handle = guest.bind_udp(40006);
        let endpoint = (IpAddress::from(destination.ip()), destination.port());
        guest.udp(handle).send_slice(b"query", endpoint)?;
        let answer = loop {
            guest.tick().await;
            if let Ok((answer, metadata)) = guest.udp(handle).recv() {
                assert_eq!(metadata.endpoint, endpoint.into());
                break answer.to_vec();
            }
        };
        assert_eq!(answer, b"answer");
        server.await??;
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn tcp_dns_to_any_address_reaches_the_resolver() -> Result<()> {
    for destination in dns_destinations() {
        tcp_dns_reaches_the_resolver(destination).await?;
    }

    Ok(())
}

async fn tcp_dns_reaches_the_resolver(destination: SocketAddr) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let resolver = TcpListener::bind("127.0.0.1:0").await?;
        let (mut guest, relay) = setup(resolver.local_addr()?);
        let handle = guest.connect(destination, 40007);
        let accepted = resolver.accept();
        tokio::pin!(accepted);
        loop {
            tokio::select! {
                accepted = &mut accepted => {
                    accepted?;
                    break;
                }
                () = guest.tick() => {}
            }
        }
        assert!(guest.socket(handle).is_active());
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

/// An IPv6 address the host reaches without IPv6 egress: IPv4's loopback, mapped into IPv6.
fn mapped_loopback(port: u16) -> SocketAddr {
    SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), port)
}

#[tokio::test]
async fn ipv6_streams_round_trip() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let destination = mapped_loopback(listener.local_addr()?.port());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let mut request = [0; 4];
            stream.read_exact(&mut request).await?;
            assert_eq!(&request, b"ping");
            stream.write_all(b"pong").await?;
            stream.shutdown().await?;
            Ok::<_, anyhow::Error>(())
        });
        let (mut guest, relay) = setup(NO_RESOLVER);
        let handle = guest.connect(destination, 40009);
        let mut sent = false;
        let mut received = Vec::new();
        while guest.socket(handle).may_recv() || !sent {
            guest.tick().await;
            let socket = guest.socket(handle);
            if !sent && socket.can_send() {
                socket.send_slice(b"ping")?;
                sent = true;
            }
            if socket.can_recv() {
                socket.recv(|bytes| {
                    received.extend_from_slice(bytes);
                    (bytes.len(), ())
                })?;
            }
        }
        assert_eq!(received, b"pong");
        server.await??;
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn a_refused_ipv6_connection_resets_the_guest_at_once() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(2), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let destination = mapped_loopback(listener.local_addr()?.port());
        drop(listener);
        let (mut guest, relay) = setup(NO_RESOLVER);
        let handle = guest.connect(destination, 40010);
        while guest.socket(handle).state() != tcp::State::Closed {
            guest.tick().await;
        }
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

/// Sends `request` on a new guest connection to `destination` from `port`, and returns what
/// comes back until the relay closes the connection, and whether it closed with a reset.
async fn exchange(
    guest: &mut Guest,
    destination: SocketAddr,
    port: u16,
    request: &[u8],
) -> Result<(Vec<u8>, bool)> {
    let handle = guest.connect(destination, port);
    let mut sent = false;
    let mut received = Vec::new();
    loop {
        guest.tick().await;
        let socket = guest.socket(handle);
        if !sent && socket.can_send() {
            socket.send_slice(request)?;
            sent = true;
        }
        if socket.can_recv() {
            socket.recv(|bytes| {
                received.extend_from_slice(bytes);
                (bytes.len(), ())
            })?;
        }
        if socket.state() == tcp::State::Closed {
            return Ok((received, true));
        }
        if sent && !socket.may_recv() {
            return Ok((received, false));
        }
    }
}

/// Accepts one connection on `listener`, reads `expected` from it, and answers `answer`.
async fn answer_once(
    listener: TcpListener,
    expected: Vec<u8>,
    answer: &'static [u8],
) -> Result<()> {
    let (mut stream, _) = listener.accept().await?;
    let mut request = vec![0; expected.len()];
    stream.read_exact(&mut request).await?;
    assert_eq!(request, expected);
    stream.write_all(answer).await?;
    stream.shutdown().await?;
    Ok(())
}

fn allow(names: &[&str]) -> NetworkPolicy {
    NetworkPolicy::new(
        Some(names.iter().map(|name| name.to_string()).collect()),
        vec![],
    )
    .unwrap()
}

#[tokio::test]
async fn an_allowed_name_is_dialed_in_place_of_the_address_the_guest_chose() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let request = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let server = tokio::spawn(answer_once(listener, request.to_vec(), b"ok"));
        let (mut guest, relay) = setup_with(NO_RESOLVER, allow(&["localhost"]));
        // A documentation address, which reaches nothing.
        let chosen = SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 7), port);
        let (received, reset) = exchange(&mut guest, chosen.into(), 40011, request).await?;
        assert_eq!((received.as_slice(), reset), (&b"ok"[..], false));
        server.await??;
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn a_name_the_allowlist_lacks_is_reset_without_dialing() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let destination = listener.local_addr()?;
        let (mut guest, relay) = setup_with(NO_RESOLVER, allow(&["example.com"]));
        let request = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let (received, reset) = exchange(&mut guest, destination, 40012, request).await?;
        assert_eq!((received.as_slice(), reset), (&b""[..], true));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn an_allowlist_resets_connections_without_a_name() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let destination = listener.local_addr()?;
        let (mut guest, relay) = setup_with(NO_RESOLVER, allow(&["localhost"]));
        let (received, reset) =
            exchange(&mut guest, destination, 40013, b"SSH-2.0-test\r\n").await?;
        assert_eq!((received.as_slice(), reset), (&b""[..], true));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn a_blocklist_lets_connections_without_a_name_through_to_their_address() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let destination = listener.local_addr()?;
        let request = b"SSH-2.0-test\r\n";
        let server = tokio::spawn(answer_once(listener, request.to_vec(), b"ok"));
        let policy = NetworkPolicy::new(None, vec!["localhost".into()]).unwrap();
        let (mut guest, relay) = setup_with(NO_RESOLVER, policy);
        let (received, reset) = exchange(&mut guest, destination, 40014, request).await?;
        assert_eq!((received.as_slice(), reset), (&b"ok"[..], false));
        server.await??;
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

/// A routed address that reaches nothing from the host.
const ROUTE: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 5), 9418));

/// Reads `stream` until its other end ends it, and returns the bytes, or `None` on a reset.
async fn read_to_end(stream: &mut TunnelStream) -> Option<Vec<u8>> {
    let mut received = Vec::new();
    loop {
        let bytes = stream.receiver.recv().await?;
        if bytes.is_empty() {
            return Some(received);
        }
        received.extend_from_slice(&bytes);
    }
}

#[tokio::test]
async fn a_routed_connection_goes_to_the_caller_whatever_the_policy() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut guest, relay, handle) =
            setup_routed(NO_RESOLVER, allow(&["example.com"]), &[ROUTE]);
        let (caller, mut routed) = mpsc::channel(1);
        handle.answer_with(Some(caller));
        let answer = tokio::spawn(async move {
            let mut routed: Routed = routed.recv().await.unwrap();
            assert_eq!(routed.destination, ROUTE);
            assert_eq!(routed.source, SocketAddr::new(GUEST.into(), 40015));
            let request = routed.stream.receiver.recv().await.unwrap();
            routed
                .stream
                .sender
                .send(Bytes::from_static(b"pong"))
                .await
                .unwrap();
            routed.stream.sender.send(Bytes::new()).await.unwrap();
            request
        });
        let (received, reset) = exchange(&mut guest, ROUTE, 40015, b"SSH-2.0-test\r\n").await?;
        assert_eq!((received.as_slice(), reset), (&b"pong"[..], false));
        assert_eq!(answer.await?, &b"SSH-2.0-test\r\n"[..]);
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn a_routed_connection_without_a_caller_is_reset() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut guest, relay, _handle) =
            setup_routed(NO_RESOLVER, NetworkPolicy::default(), &[ROUTE]);
        let (received, reset) = exchange(&mut guest, ROUTE, 40016, b"hello").await?;
        assert_eq!((received.as_slice(), reset), (&b""[..], true));
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn a_caller_that_drops_its_end_resets_the_guest() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut guest, relay, handle) =
            setup_routed(NO_RESOLVER, NetworkPolicy::default(), &[ROUTE]);
        let (caller, mut routed) = mpsc::channel(1);
        handle.answer_with(Some(caller));
        let refuse = tokio::spawn(async move { drop(routed.recv().await) });
        let (received, reset) = exchange(&mut guest, ROUTE, 40017, b"hello").await?;
        assert_eq!((received.as_slice(), reset), (&b""[..], true));
        refuse.await?;
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn the_host_opens_a_connection_to_a_port_on_the_guest() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut guest, relay, handle) = setup_routed(NO_RESOLVER, NetworkPolicy::default(), &[]);
        let listening = guest.listen(3000);
        let connect = tokio::spawn(async move {
            let mut stream = handle
                .connect(NonZeroU16::new(3000).unwrap())
                .await
                .unwrap();
            stream
                .sender
                .send(Bytes::from_static(b"GET /"))
                .await
                .unwrap();
            stream.sender.send(Bytes::new()).await.unwrap();
            read_to_end(&mut stream).await
        });
        let mut received = Vec::new();
        let mut answered = false;
        while !connect.is_finished() {
            guest.tick().await;
            let socket = guest.socket(listening);
            if socket.can_recv() {
                socket.recv(|bytes| {
                    received.extend_from_slice(bytes);
                    (bytes.len(), ())
                })?;
            }
            if !answered && !socket.may_recv() && socket.state() == tcp::State::CloseWait {
                assert_eq!(
                    socket.remote_endpoint().unwrap().addr,
                    IpAddress::from(GATEWAY)
                );
                socket.send_slice(b"200 OK")?;
                socket.close();
                answered = true;
            }
        }
        assert_eq!(received, b"GET /");
        assert_eq!(connect.await?, Some(b"200 OK".to_vec()));
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn a_guest_port_nothing_listens_on_resets_the_stream() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut guest, relay, handle) = setup_routed(NO_RESOLVER, NetworkPolicy::default(), &[]);
        let connect = tokio::spawn(async move {
            let mut stream = handle
                .connect(NonZeroU16::new(3001).unwrap())
                .await
                .unwrap();
            read_to_end(&mut stream).await
        });
        while !connect.is_finished() {
            guest.tick().await;
        }
        assert_eq!(connect.await?, None);
        drop(guest);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn a_relay_that_ended_refuses_new_connections_into_the_guest() -> Result<()> {
    let (guest, relay, handle) = setup_routed(NO_RESOLVER, NetworkPolicy::default(), &[]);
    drop(guest);
    relay.await?;
    assert!(
        handle
            .connect(NonZeroU16::new(3000).unwrap())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn a_handle_reaches_each_relay_bound_to_it_in_turn() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let handle = Relay::default();
        let port = NonZeroU16::new(3000).unwrap();
        assert!(handle.connect(port).await.is_err(), "no relay is bound yet");
        let (caller, mut routed) = mpsc::channel(1);
        handle.answer_with(Some(caller));

        let (first, relay) = setup_bound(NO_RESOLVER, NetworkPolicy::default(), &[ROUTE], &handle);
        drop(first);
        relay.await?;
        assert!(handle.connect(port).await.is_err(), "the bound relay ended");

        let (mut second, relay) =
            setup_bound(NO_RESOLVER, NetworkPolicy::default(), &[ROUTE], &handle);
        assert!(
            handle.connect(port).await.is_ok(),
            "the next relay is bound"
        );
        let answered = tokio::spawn(async move { routed.recv().await.map(|r| r.destination) });
        exchange(&mut second, ROUTE, 40018, b"hello").await?;
        assert_eq!(answered.await?, Some(ROUTE));
        drop(second);
        relay.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
