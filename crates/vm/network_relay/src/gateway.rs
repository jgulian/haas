use std::collections::VecDeque;
use std::future::poll_fn;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use smoltcp::iface::{Config, Interface, SocketHandle, SocketSet};
use smoltcp::phy::{self, ChecksumCapabilities, Device, DeviceCapabilities, Medium};
use smoltcp::socket::{AnySocket, tcp};
use smoltcp::time::Instant;
use smoltcp::wire::{
    HardwareAddress, IpAddress, IpCidr, IpProtocol, Ipv4Packet, Ipv4Repr, TcpPacket, UdpPacket,
    UdpRepr,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};

use crate::capability::write_to_guest;
use crate::requested_host::RequestedHost;
use crate::{NetworkRelayConfig, dns};
use machine::Control;

/// The default gateway address for sessions without explicit assignments.
pub(crate) const ADDRESS: Ipv4Addr = Ipv4Addr::new(10, 0, 1, 1);
const DNS_PORT: u16 = 53;
/// The MTU of the guest's tun interface, Linux's default, which
/// `interface.py` keeps.
const MTU: usize = 1500;
/// The bytes the stack holds for each direction of a connection.
const SOCKET_BUFFER: usize = 64 * 1024;
/// The most bytes read from a dialed connection at a time.
const READ_BUFFER: usize = 16 * 1024;
/// The most bytes the guest sends on a connection before they must have
/// named its host: a whole TLS record.
const MOST_FIRST_BYTES: usize = 5 + 16 * 1024;

/// Takes the packets a guest sends outside its session's network, and carries
/// its HTTP and HTTPS connections and DNS queries for the hosts its config
/// allows out from the worker. Its own TCP/IP stack (smoltcp) ends each TCP
/// connection the guest opens, and the worker dials the host the connection
/// asks for and copies bytes between the two ([`Shared::carry`]). It answers
/// DNS queries to HaaS Control from the worker's resolver ([`dns::answer`]).
/// Everything else is dropped.
///
/// Nothing of it is saved, so a connection open at a checkpoint is reset
/// after a restore. Its tasks stop when it's dropped.
pub(crate) struct Gateway {
    shared: Arc<Shared>,
    /// The task that polls the stack whenever it changes or its next deadline
    /// passes ([`Shared::drive`]).
    driver: JoinHandle<()>,
}

/// What the gateway shares with its tasks.
struct Shared {
    config: NetworkRelayConfig,
    stack: Mutex<Stack>,
    /// Notified after each change to `stack`, so the driver polls it.
    changed: Notify,
}

/// smoltcp's interface and sockets, with the tasks that use them.
struct Stack {
    interface: Interface,
    device: Queues,
    sockets: SocketSet<'static>,
    /// Sockets whose connections [`Shared::carry`] is done with, which are
    /// removed once smoltcp is too.
    ended: Vec<SocketHandle>,
    /// The connections being carried and the DNS queries being answered.
    tasks: JoinSet<()>,
}

/// The device smoltcp's interface reads and writes packets on.
#[derive(Default)]
struct Queues {
    /// Packets from the guest, waiting for the interface.
    received: VecDeque<Vec<u8>>,
    /// Packets the interface made for the guest, waiting to be written to it.
    sent: Vec<Vec<u8>>,
}

/// A packet from the guest, which [`Queues`] gives the interface.
struct ReceivedToken(Vec<u8>);

/// Where the interface makes a packet for the guest, onto [`Queues::sent`].
struct SentToken<'a>(&'a mut Vec<Vec<u8>>);

impl Drop for Gateway {
    fn drop(&mut self) {
        self.driver.abort();
        self.shared.stack.lock().unwrap().tasks.abort_all();
    }
}

impl Gateway {
    /// Starts a gateway for the guest of `control`'s machine, which `config`
    /// configures.
    pub(crate) fn start(control: &Control, config: NetworkRelayConfig) -> Gateway {
        let shared = Arc::new(Shared {
            stack: Mutex::new(Stack::new(config.haas_control())),
            config,
            changed: Notify::new(),
        });
        let driver = tokio::spawn(Arc::clone(&shared).drive(control.clone()));

        Gateway { shared, driver }
    }

    /// Takes `packet`, which the guest sent outside its session's network.
    pub(crate) fn receive(&self, packet: Vec<u8>, control: &Control) {
        let Ok(ip) = Ipv4Packet::new_checked(&packet[..]) else {
            return;
        };
        match ip.next_header() {
            IpProtocol::Tcp => {
                let Ok(tcp) = TcpPacket::new_checked(ip.payload()) else {
                    return;
                };
                let opening = tcp.syn() && !tcp.ack();
                let guest = SocketAddrV4::new(ip.src_addr(), tcp.src_port());
                let destination = SocketAddrV4::new(ip.dst_addr(), tcp.dst_port());
                self.receive_tcp(packet, opening, guest, destination, control);
            }
            IpProtocol::Udp => {
                let Ok(udp) = UdpPacket::new_checked(ip.payload()) else {
                    return;
                };
                if ip.dst_addr() == self.shared.config.haas_control() && udp.dst_port() == DNS_PORT
                {
                    let guest = SocketAddrV4::new(ip.src_addr(), udp.src_port());
                    self.answer_dns(udp.payload().to_vec(), guest, control);
                }
            }
            _ => {}
        }
    }

    /// Takes `packet`, a TCP segment from `guest` to `destination`, into the
    /// stack. When it's `opening` a connection the stack has no socket for, a
    /// new socket ends the connection, and [`Shared::carry`] carries it to
    /// `destination`'s port. The stack is polled before the socket is carried,
    /// so the socket has taken the opening segment. A segment no socket takes
    /// is answered with a reset.
    fn receive_tcp(
        &self,
        packet: Vec<u8>,
        opening: bool,
        guest: SocketAddrV4,
        destination: SocketAddrV4,
        control: &Control,
    ) {
        let mut stack = self.shared.stack.lock().unwrap();
        let socket = if opening && !stack.connects(guest, destination) {
            stack.listen(destination)
        } else {
            None
        };
        stack.device.received.push_back(packet);
        stack.poll(control);
        if let Some(socket) = socket {
            stack
                .tasks
                .spawn(Arc::clone(&self.shared).carry(socket, destination.port()));
        }
        drop(stack);
        self.shared.changed.notify_one();
    }

    /// Answers `query`, a DNS query `guest` sent to HaaS Control, once the
    /// worker's resolver has.
    fn answer_dns(&self, query: Vec<u8>, guest: SocketAddrV4, control: &Control) {
        let control = control.clone();
        let shared = Arc::clone(&self.shared);
        self.shared.stack.lock().unwrap().tasks.spawn(async move {
            if let Some(answer) = dns::answer(&query, &shared.config).await {
                let gateway = SocketAddrV4::new(shared.config.haas_control(), DNS_PORT);
                write_to_guest(&control, udp_packet(gateway, guest, &answer));
            }
        });
    }
}

impl Shared {
    /// Polls the stack for the guest of `control`'s machine each time it
    /// changes, and when smoltcp's next deadline passes, for its
    /// retransmissions and timeouts.
    async fn drive(self: Arc<Self>, control: Control) {
        loop {
            let next_deadline = {
                let mut stack = self.stack.lock().unwrap();
                stack.poll(&control);
                let stack = &mut *stack;
                stack.interface.poll_delay(Instant::now(), &stack.sockets)
            };
            match next_deadline {
                Some(delay) => {
                    tokio::select! {
                        () = self.changed.notified() => {}
                        () = tokio::time::sleep(delay.into()) => {}
                    }
                }
                None => self.changed.notified().await,
            }
        }
    }

    /// Carries the guest's connection that `socket` ends to `port` on the host
    /// it asks for ([`Self::dial`]), until both sides stop sending, then marks
    /// `socket` ended. A connection that isn't dialed is reset.
    async fn carry(self: Arc<Self>, socket: SocketHandle, port: u16) {
        match self.dial(socket, port).await {
            Some(outside) => {
                let (from_outside, to_outside) = outside.into_split();
                tokio::join!(
                    self.to_outside(socket, to_outside),
                    self.to_guest(socket, from_outside),
                );
            }
            None => self.change_socket(socket, tcp::Socket::abort),
        }

        self.stack.lock().unwrap().ended.push(socket);
        self.changed.notify_one();
    }

    /// Reads what the guest sends first on `socket` until it names a host
    /// ([`RequestedHost`]), within [`MOST_FIRST_BYTES`], and if the config
    /// allows the host, dials `port` on it from the worker, resolving its name
    /// there, and passes it those first bytes. Gives `None` if the guest names
    /// no host, or one the config doesn't allow, or the dial fails.
    async fn dial(&self, socket: SocketHandle, port: u16) -> Option<TcpStream> {
        let mut first_bytes = Vec::new();
        let host = loop {
            match RequestedHost::of(&first_bytes) {
                RequestedHost::Named(host) => break host,
                RequestedHost::NeedsMore if first_bytes.len() < MOST_FIRST_BYTES => {
                    let more = poll_fn(|context| self.poll_receive(socket, context)).await?;
                    first_bytes.extend(more);
                }
                RequestedHost::NeedsMore | RequestedHost::Unnamed => return None,
            }
        };
        if !matches!(port, 80 | 443) || !self.config.allows(&host) {
            return None;
        }

        // TODO: Also exclude public IPs belonging to the worker or its LAN.
        // Dial the checked addresses directly. Resolving the name a second
        // time could otherwise give us a private address.
        let addresses: Vec<_> = dns::resolve(&host)
            .await?
            .into_iter()
            .map(|ip| SocketAddr::from((ip, port)))
            .collect();
        let mut outside = TcpStream::connect(addresses.as_slice()).await.ok()?;
        outside.write_all(&first_bytes).await.ok()?;

        Some(outside)
    }

    /// Changes `socket` with `change`.
    fn change_socket(&self, socket: SocketHandle, change: impl FnOnce(&mut tcp::Socket<'static>)) {
        change(
            self.stack
                .lock()
                .unwrap()
                .sockets
                .get_mut::<tcp::Socket>(socket),
        );
        self.changed.notify_one();
    }

    /// Takes the bytes the guest has sent on `socket`, or gives `None` once it
    /// sends no more.
    fn poll_receive(&self, socket: SocketHandle, context: &mut Context) -> Poll<Option<Vec<u8>>> {
        let mut stack = self.stack.lock().unwrap();
        let socket = stack.sockets.get_mut::<tcp::Socket>(socket);
        if socket.can_recv() {
            let bytes = socket
                .recv(|buffer| (buffer.len(), buffer.to_vec()))
                .expect("A socket that can receive receives");
            drop(stack);
            self.changed.notify_one();

            return Poll::Ready(Some(bytes));
        }
        if socket.may_recv() || socket.state() == tcp::State::SynReceived {
            socket.register_recv_waker(context.waker());

            return Poll::Pending;
        }

        Poll::Ready(None)
    }

    /// Puts as many of `bytes` as `socket` has room for into it for the guest,
    /// and gives how many, or `None` once the guest takes no more.
    fn poll_send(
        &self,
        socket: SocketHandle,
        bytes: &[u8],
        context: &mut Context,
    ) -> Poll<Option<usize>> {
        let mut stack = self.stack.lock().unwrap();
        let socket = stack.sockets.get_mut::<tcp::Socket>(socket);
        if socket.can_send() {
            let sent = socket
                .send_slice(bytes)
                .expect("A socket that can send sends");
            drop(stack);
            self.changed.notify_one();

            return Poll::Ready(Some(sent));
        }
        if socket.may_send() || socket.state() == tcp::State::SynReceived {
            socket.register_send_waker(context.waker());

            return Poll::Pending;
        }

        Poll::Ready(None)
    }

    /// Is ready once the guest takes no more on `socket`.
    fn poll_gone(&self, socket: SocketHandle, context: &mut Context) -> Poll<()> {
        let mut stack = self.stack.lock().unwrap();
        let socket = stack.sockets.get_mut::<tcp::Socket>(socket);
        if socket.may_send() || socket.state() == tcp::State::SynReceived {
            socket.register_send_waker(context.waker());

            return Poll::Pending;
        }

        Poll::Ready(())
    }

    /// Copies what the guest sends on `socket` to `outside`, and closes
    /// `outside` for writing once the guest stops sending. A failed write
    /// resets the guest's connection.
    async fn to_outside(&self, socket: SocketHandle, mut outside: OwnedWriteHalf) {
        while let Some(bytes) = poll_fn(|context| self.poll_receive(socket, context)).await {
            if outside.write_all(&bytes).await.is_err() {
                self.change_socket(socket, tcp::Socket::abort);

                return;
            }
        }
        let _ = outside.shutdown().await;
    }

    /// Copies what `outside` sends to the guest on `socket`, and closes
    /// `socket` once `outside` stops sending. It stops early once the guest
    /// takes no more, and a failed read resets the guest's connection.
    async fn to_guest(&self, socket: SocketHandle, mut outside: OwnedReadHalf) {
        let mut buffer = vec![0; READ_BUFFER];
        loop {
            let read = tokio::select! {
                read = outside.read(&mut buffer) => read,
                () = poll_fn(|context| self.poll_gone(socket, context)) => return,
            };
            let length = match read {
                Ok(0) => {
                    self.change_socket(socket, tcp::Socket::close);

                    return;
                }
                Ok(length) => length,
                Err(_) => {
                    self.change_socket(socket, tcp::Socket::abort);

                    return;
                }
            };
            let mut sent = 0;
            while sent < length {
                let bytes = &buffer[sent..length];
                let Some(more) = poll_fn(|context| self.poll_send(socket, bytes, context)).await
                else {
                    return;
                };
                sent += more;
            }
        }
    }
}

impl Stack {
    /// A stack with no sockets, which takes every packet the guest sends it.
    fn new(address: Ipv4Addr) -> Stack {
        let mut device = Queues::default();
        let mut interface = Interface::new(
            Config::new(HardwareAddress::Ip),
            &mut device,
            Instant::now(),
        );
        interface.update_ip_addrs(|addresses| {
            addresses
                .push(IpCidr::new(IpAddress::Ipv4(address), 32))
                .expect("A new interface has room for an address");
        });
        // With a route to everything and any address its own, it takes every
        // packet and answers the guest from each packet's destination.
        interface
            .routes_mut()
            .add_default_ipv4_route(address)
            .expect("A new interface has room for a route");
        interface.set_any_ip(true);

        Stack {
            interface,
            device,
            sockets: SocketSet::new(Vec::new()),
            ended: Vec::new(),
            tasks: JoinSet::new(),
        }
    }

    /// Whether a socket carries the connection from `guest` to `destination`.
    fn connects(&self, guest: SocketAddrV4, destination: SocketAddrV4) -> bool {
        self.sockets
            .iter()
            .filter_map(|(_, socket)| tcp::Socket::downcast(socket))
            .any(|socket| {
                socket.local_endpoint() == Some(destination.into())
                    && socket.remote_endpoint() == Some(guest.into())
            })
    }

    /// Adds a socket that ends the guest's connection to `destination`. A
    /// connection to port 0 can't be ended.
    fn listen(&mut self, destination: SocketAddrV4) -> Option<SocketHandle> {
        if destination.port() == 0 {
            return None;
        }
        let mut socket = tcp::Socket::new(
            tcp::SocketBuffer::new(vec![0; SOCKET_BUFFER]),
            tcp::SocketBuffer::new(vec![0; SOCKET_BUFFER]),
        );
        socket
            .listen(destination)
            .expect("A new socket listens on a port that isn't 0");

        Some(self.sockets.add(socket))
    }

    /// Polls the interface, writes the packets it makes to the guest of
    /// `control`'s machine, and removes the ended sockets smoltcp is done
    /// with: closed, waiting out their close, or back to listening after the
    /// guest reset the connection before it opened.
    fn poll(&mut self, control: &Control) {
        self.interface
            .poll(Instant::now(), &mut self.device, &mut self.sockets);
        for packet in self.device.sent.drain(..) {
            write_to_guest(control, packet);
        }

        let sockets = &mut self.sockets;
        self.ended.retain(|socket| {
            let state = sockets.get::<tcp::Socket>(*socket).state();
            let done = matches!(
                state,
                tcp::State::Closed | tcp::State::TimeWait | tcp::State::Listen
            );
            if done {
                sockets.remove(*socket);
            }

            !done
        });
        while let Some(finished) = self.tasks.try_join_next() {
            finished.expect("A gateway task doesn't panic");
        }
    }
}

impl phy::RxToken for ReceivedToken {
    fn consume<R, F>(self, f: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        f(&self.0)
    }
}

impl phy::TxToken for SentToken<'_> {
    fn consume<R, F>(self, length: usize, f: F) -> R
    where
        F: FnOnce(&mut [u8]) -> R,
    {
        let mut packet = vec![0; length];
        let result = f(&mut packet);
        self.0.push(packet);

        result
    }
}

impl Device for Queues {
    type RxToken<'a> = ReceivedToken;
    type TxToken<'a> = SentToken<'a>;

    fn receive(&mut self, _timestamp: Instant) -> Option<(ReceivedToken, SentToken<'_>)> {
        let packet = self.received.pop_front()?;

        Some((ReceivedToken(packet), SentToken(&mut self.sent)))
    }

    fn transmit(&mut self, _timestamp: Instant) -> Option<SentToken<'_>> {
        Some(SentToken(&mut self.sent))
    }

    fn capabilities(&self) -> DeviceCapabilities {
        let mut capabilities = DeviceCapabilities::default();
        capabilities.medium = Medium::Ip;
        capabilities.max_transmission_unit = MTU;

        capabilities
    }
}

/// The IPv4 packet carrying the UDP datagram `payload` from `from` to `to`.
fn udp_packet(from: SocketAddrV4, to: SocketAddrV4, payload: &[u8]) -> Vec<u8> {
    let udp = UdpRepr {
        src_port: from.port(),
        dst_port: to.port(),
    };
    let ip = Ipv4Repr {
        src_addr: *from.ip(),
        dst_addr: *to.ip(),
        next_header: IpProtocol::Udp,
        payload_len: udp.header_len() + payload.len(),
        hop_limit: 64,
    };
    let checksums = ChecksumCapabilities::default();
    let mut packet = vec![0; ip.buffer_len() + ip.payload_len];
    ip.emit(&mut Ipv4Packet::new_unchecked(&mut packet[..]), &checksums);
    udp.emit(
        &mut UdpPacket::new_unchecked(&mut packet[ip.buffer_len()..]),
        &IpAddress::Ipv4(*from.ip()),
        &IpAddress::Ipv4(*to.ip()),
        payload.len(),
        |buffer| buffer.copy_from_slice(payload),
        &checksums,
    );

    packet
}
