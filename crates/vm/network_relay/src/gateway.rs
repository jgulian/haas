use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::poll_fn;
use std::iter;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{AUTHORIZATION, CONTENT_LENGTH};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Response, StatusCode};
use hyper_util::rt::TokioIo;
use reqwest::{Client, redirect};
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
use tracing::warn;

use crate::exchange::{self, Exchange, Exchanges, Reply, Request};
use crate::guest_stream::GuestStream;
use crate::requested_host::RequestedHost;
use crate::route::RouteCheckpoint;
use crate::{NetworkRelayConfig, dns};
use machine::{Control, VmStateChange};

/// The default gateway address for sessions without explicit assignments.
pub(crate) const ADDRESS: Ipv4Addr = Ipv4Addr::new(10, 0, 1, 1);
const DNS_PORT: u16 = 53;
/// The port of the gateway's address it serves HTTP on.
const HTTP_PORT: u16 = 80;
/// The most bytes of a routed request's body, which the gateway holds whole.
const MOST_REQUEST_BYTES: usize = 32 * 1024 * 1024;
/// The MTU of the guest's network card ([`domain::network`]), Linux's default.
const MTU: usize = 1500;
/// The bytes the stack holds for each direction of a connection.
const SOCKET_BUFFER: usize = 64 * 1024;
/// The lowest port the gateway opens a connection to the guest from, the first
/// of the ports IANA leaves for this.
const LOWEST_OWN_PORT: u16 = 49152;
/// The most bytes read from a dialed connection at a time.
const READ_BUFFER: usize = 16 * 1024;
/// The most bytes the guest sends on a connection before they must have
/// named its host: a whole TLS record.
const MOST_FIRST_BYTES: usize = 5 + 16 * 1024;

/// Takes the packets a guest sends to HaaS Control or outside its session's
/// network, and carries its HTTP and HTTPS connections and DNS queries for the
/// hosts its config allows out from the worker. Its own TCP/IP stack (smoltcp)
/// ends each TCP connection the guest opens, and the worker dials the host the
/// connection asks for and copies bytes between the two ([`Shared::carry`]).
/// It answers DNS queries to HaaS Control from the worker's resolver
/// ([`dns::answer`]), and connections to HaaS Control's port 80 it serves
/// itself ([`Shared::serve`]). Everything else is dropped.
///
/// Its connections aren't saved, so one open at a checkpoint is reset after a
/// restore. Only its routed requests are ([`Gateway::save`]). Its tasks stop
/// when it's dropped.
pub(crate) struct Gateway {
    shared: Arc<Shared>,
    /// The task that polls the stack whenever it changes or its next deadline
    /// passes ([`Shared::drive`]).
    driver: JoinHandle<()>,
}

/// What the gateway shares with its tasks.
pub(crate) struct Shared {
    config: NetworkRelayConfig,
    /// The routed requests the guest hasn't been given the reply to.
    pub(crate) exchanges: Exchanges,
    /// Sends the routed requests on. It follows no redirect, so the guest is
    /// given it, and a route's credentials go nowhere else.
    client: Client,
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
    /// configures, with the `saved` exchanges, and sends on again each of
    /// their requests that has no reply.
    pub(crate) fn start(
        control: &Control,
        config: NetworkRelayConfig,
        saved: Vec<Exchange>,
    ) -> Gateway {
        let client = Client::builder()
            .redirect(redirect::Policy::none())
            .build()
            .expect("An HTTP client can be made");
        let shared = Arc::new(Shared {
            stack: Mutex::new(Stack::new(config.haas_control())),
            config,
            exchanges: Exchanges::restore(saved),
            client,
            changed: Notify::new(),
        });
        for id in shared.exchanges.unreplied() {
            shared.start_sending(id, control, false);
        }
        let driver = tokio::spawn(Arc::clone(&shared).drive(control.clone()));

        Gateway { shared, driver }
    }

    /// The routed requests to save, each with its reply if it has one
    /// ([`Exchanges::save`]).
    pub(crate) fn save(&self) -> Vec<Exchange> {
        self.shared.exchanges.save()
    }

    /// Notes what the checkpoint being taken holds ([`Exchanges::mark_saved`]).
    pub(crate) fn checkpoint_taken(&self) {
        self.shared.exchanges.mark_saved();
    }

    /// Takes it that the last checkpoint taken, or the one the gateway was
    /// started from, committed ([`Exchanges::commit`]).
    pub(crate) fn checkpoint_complete(&self) {
        self.shared.exchanges.commit();
    }

    /// Opens a connection from HaaS Control to `guest`, an address and port of
    /// the guest's, and gives it once the guest accepts it, or `None` if the
    /// guest refuses it.
    pub(crate) async fn connect(&self, guest: SocketAddrV4) -> Option<GuestStream> {
        let socket = self
            .shared
            .stack
            .lock()
            .unwrap()
            .connect(self.shared.config.haas_control(), guest);
        self.shared.changed.notify_one();
        let stream = GuestStream {
            shared: Arc::clone(&self.shared),
            socket,
            delivering: Arc::default(),
        };

        poll_fn(|context| self.shared.poll_accepted(socket, context))
            .await
            .then_some(stream)
    }

    /// Takes `packet`, which the guest sent to HaaS Control or outside its
    /// session's network.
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
    /// new socket ends the connection, and [`Shared::serve`] serves it if it's
    /// to HaaS Control's HTTP port, or [`Shared::carry`] carries it to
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
            let shared = Arc::clone(&self.shared);
            let address = self.shared.config.haas_control();
            if destination == SocketAddrV4::new(address, HTTP_PORT) {
                stack.tasks.spawn(shared.serve(socket, control.clone()));
            } else {
                stack.tasks.spawn(shared.carry(socket, destination.port()));
            }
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
                control.send_packet(&udp_packet(gateway, guest, &answer));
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

    /// Serves HTTP/1.1 on the guest's connection that `socket` ends, answering
    /// each request as [`Self::answer`] does.
    async fn serve(self: Arc<Self>, socket: SocketHandle, control: Control) {
        let delivering = Arc::new(Mutex::new(Vec::new()));
        let stream = GuestStream {
            shared: Arc::clone(&self),
            socket,
            delivering: Arc::clone(&delivering),
        };
        let service = service_fn(|request| {
            let shared = Arc::clone(&self);
            let control = control.clone();
            let delivering = Arc::clone(&delivering);
            async move { Ok::<_, Infallible>(shared.answer(request, &control, &delivering).await) }
        });
        // It fails when the guest breaks the connection or HTTP, which only
        // ends the connection.
        let _ = http1::Builder::new()
            .serve_connection(TokioIo::new(stream), service)
            .await;
    }

    /// Answers `request`, which the guest sent: 404 without a route for it
    /// ([`NetworkRelayConfig::route`]), and otherwise the reply of the
    /// exchange a save holds for the same request ([`Exchanges::claim`]), or of
    /// a new one whose request is sent on. The reply's exchange is added to
    /// `delivering`. It's 502 when there's no reply to give.
    async fn answer(
        self: Arc<Self>,
        request: hyper::Request<Incoming>,
        control: &Control,
        delivering: &Mutex<Vec<u64>>,
    ) -> Response<Full<Bytes>> {
        let (head, body) = request.into_parts();
        let path_and_query = head
            .uri
            .path_and_query()
            .map_or("/", |path_and_query| path_and_query.as_str())
            .to_owned();
        let Some(route) = self
            .config
            .route(head.uri.path())
            .filter(|route| route.url_for(&path_and_query).is_some())
        else {
            return status_response(StatusCode::NOT_FOUND);
        };
        let Ok(body) = Limited::new(body, MOST_REQUEST_BYTES).collect().await else {
            return status_response(StatusCode::PAYLOAD_TOO_LARGE);
        };
        let request = Request {
            method: head.method.as_str().to_owned(),
            path_and_query,
            headers: exchange::end_to_end(&head.headers),
            body: body.to_bytes().into(),
        };
        let id = self.exchanges.claim(&request).unwrap_or_else(|| {
            let id = self.exchanges.add(request);
            self.start_sending(id, control, true);

            id
        });

        let Some(reply) = self.exchanges.reply(id, route.checkpoint).await else {
            return status_response(StatusCode::BAD_GATEWAY);
        };
        let mut response = Response::new(Full::new(reply.body));
        *response.status_mut() = StatusCode::from_u16(reply.status).expect("A reply has a status");
        *response.headers_mut() = exchange::header_map(&reply.headers);
        delivering.lock().unwrap().push(id);

        response
    }

    /// Sends on the request of exchange `id` in a task of its own, as
    /// [`Self::send_on`] does, so it goes on if the guest's connection doesn't.
    fn start_sending(self: &Arc<Self>, id: u64, control: &Control, new: bool) {
        let sending = Arc::clone(self).send_on(id, control.clone(), new);
        self.stack.lock().unwrap().tasks.spawn(sending);
    }

    /// Sends the request of exchange `id` to its route's server and keeps the
    /// reply, checkpointing as the route says ([`RouteCheckpoint`]). A `new`
    /// request asks for the checkpoint that holds it; one from a save is
    /// already in one. If the server can't be reached or read, the exchange is
    /// removed, so no failure is kept.
    async fn send_on(self: Arc<Self>, id: u64, control: Control, new: bool) {
        let Exchange {
            request,
            idempotency_key,
            ..
        } = self.exchanges.get(id);
        let path = request.path_and_query.split('?').next().unwrap_or_default();
        let route = self.config.route(path).expect("A kept request has a route");
        if route.checkpoint == RouteCheckpoint::OnRequestAndReply {
            if new {
                control.request_checkpoint(false, VmStateChange::None);
            }
            self.exchanges.committed_request(id).await;
        }

        let method =
            Method::from_bytes(request.method.as_bytes()).expect("A saved request has a method");
        let url = route
            .url_for(&request.path_and_query)
            .expect("A kept request's path stays under its route's");
        let mut headers = exchange::header_map(&request.headers);
        headers.remove("host");
        headers.remove("expect");
        if route.credentials.is_some() {
            headers.remove(AUTHORIZATION);
        }
        headers.insert(
            "idempotency-key",
            idempotency_key.parse().expect("A UUID is a header value"),
        );
        let mut sending = self
            .client
            .request(method.clone(), url)
            .headers(headers)
            .body(request.body);
        if let Some(credentials) = &route.credentials {
            sending = sending.bearer_auth(credentials);
        }

        let reply = async {
            let response = sending.send().await?;
            let status = response.status().as_u16();
            let mut headers = exchange::end_to_end(response.headers());
            // A reply to HEAD has no body, so only the server knows its length.
            if method == Method::HEAD
                && let Some(length) = response.headers().get(CONTENT_LENGTH)
            {
                headers.push((
                    CONTENT_LENGTH.as_str().to_owned(),
                    length.as_bytes().to_vec(),
                ));
            }
            let body = response.bytes().await?;

            Ok::<_, reqwest::Error>(Reply {
                status,
                headers,
                body,
            })
        };
        match reply.await {
            Ok(reply) => {
                self.exchanges.set_reply(id, reply);
                // Asked for after the reply is kept, so the save it leads to
                // holds it.
                if route.checkpoint != RouteCheckpoint::Never {
                    control.request_checkpoint(false, VmStateChange::None);
                }
            }
            Err(error) => {
                warn!(
                    "A request to {} failed: {:?}",
                    route.url,
                    error.without_url()
                );
                self.exchanges.remove(id);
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

        self.end(socket);
    }

    /// Marks `socket`, whose connection nothing uses any more, ended.
    pub(crate) fn end(&self, socket: SocketHandle) {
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
                    let more =
                        poll_fn(|context| self.poll_receive(socket, usize::MAX, context)).await?;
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
    pub(crate) fn change_socket(
        &self,
        socket: SocketHandle,
        change: impl FnOnce(&mut tcp::Socket<'static>),
    ) {
        change(
            self.stack
                .lock()
                .unwrap()
                .sockets
                .get_mut::<tcp::Socket>(socket),
        );
        self.changed.notify_one();
    }

    /// Is ready with whether the guest accepted the connection `socket` opens
    /// once it has answered.
    fn poll_accepted(&self, socket: SocketHandle, context: &mut Context) -> Poll<bool> {
        let mut stack = self.stack.lock().unwrap();
        let socket = stack.sockets.get_mut::<tcp::Socket>(socket);
        match socket.state() {
            tcp::State::SynSent | tcp::State::SynReceived => {
                socket.register_send_waker(context.waker());

                Poll::Pending
            }
            tcp::State::Closed => Poll::Ready(false),
            _ => Poll::Ready(true),
        }
    }

    /// Takes up to `most` of the bytes the guest has sent on `socket`, or gives
    /// `None` once it sends no more.
    pub(crate) fn poll_receive(
        &self,
        socket: SocketHandle,
        most: usize,
        context: &mut Context,
    ) -> Poll<Option<Vec<u8>>> {
        let mut stack = self.stack.lock().unwrap();
        let socket = stack.sockets.get_mut::<tcp::Socket>(socket);
        if socket.can_recv() {
            let bytes = socket
                .recv(|buffer| {
                    let length = buffer.len().min(most);

                    (length, buffer[..length].to_vec())
                })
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
    pub(crate) fn poll_send(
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

    /// Is ready with `true` once the guest has acknowledged every byte sent on
    /// `socket`, or with `false` once it can't any more.
    pub(crate) fn poll_acknowledged(
        &self,
        socket: SocketHandle,
        context: &mut Context,
    ) -> Poll<bool> {
        let mut stack = self.stack.lock().unwrap();
        let socket = stack.sockets.get_mut::<tcp::Socket>(socket);
        // A reset closes the socket without its bytes having arrived.
        if socket.state() == tcp::State::Closed {
            return Poll::Ready(false);
        }
        if socket.send_queue() == 0 {
            return Poll::Ready(true);
        }
        socket.register_send_waker(context.waker());

        Poll::Pending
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
        while let Some(bytes) =
            poll_fn(|context| self.poll_receive(socket, usize::MAX, context)).await
        {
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
        let mut socket = new_socket();
        socket
            .listen(destination)
            .expect("A new socket listens on a port that isn't 0");

        Some(self.sockets.add(socket))
    }

    /// Adds a socket that opens a connection from `address` to `guest`, whose
    /// port isn't 0. Its own port is a random one, since a restored guest may
    /// still hold connections to ports the gateway used before the restore.
    fn connect(&mut self, address: Ipv4Addr, guest: SocketAddrV4) -> SocketHandle {
        let own = iter::repeat_with(|| fastrand::u16(LOWEST_OWN_PORT..))
            .map(|port| SocketAddrV4::new(address, port))
            .find(|own| !self.connects(guest, *own))
            .expect("The search only ends at an unused port");
        let mut socket = new_socket();
        socket
            .connect(self.interface.context(), guest, own)
            .expect("A new socket connects to a port that isn't 0");

        self.sockets.add(socket)
    }

    /// Polls the interface, writes the packets it makes to the guest of
    /// `control`'s machine, and removes the ended sockets smoltcp is done
    /// with: closed, waiting out their close, or back to listening after the
    /// guest reset the connection before it opened.
    fn poll(&mut self, control: &Control) {
        self.interface
            .poll(Instant::now(), &mut self.device, &mut self.sockets);
        for packet in self.device.sent.drain(..) {
            control.send_packet(&packet);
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

/// A socket with no connection.
fn new_socket() -> tcp::Socket<'static> {
    tcp::Socket::new(
        tcp::SocketBuffer::new(vec![0; SOCKET_BUFFER]),
        tcp::SocketBuffer::new(vec![0; SOCKET_BUFFER]),
    )
}

/// A response with `status` and nothing else.
fn status_response(status: StatusCode) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::default());
    *response.status_mut() = status;

    response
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
