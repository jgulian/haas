use std::time::SystemTime;

use futures_util::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::run_to_exit;
use domain::Domain;
use domain::capabilities::list::Capabilities;
use file_store::local::LocalFileStore;
use guest_tools::GuestTools;
use network_relay::{Destination, HostPattern, Match, NetworkRelay, Route};

const GUEST_SERVER: &str = r#"import os, socket
listener = socket.create_server(("127.0.0.1", 4500))
if os.fork():
    os._exit(0)
connection, _ = listener.accept()
connection.sendall(b"got " + connection.recv(4))
connection.close()
"#;

const GUEST_SERVER_ANSWERING_AT_THE_END: &str = r#"import os, socket
listener = socket.create_server(("127.0.0.1", 4500))
if os.fork():
    os._exit(0)
while True:
    connection, _ = listener.accept()
    connection.sendall(b"ready ")
    connection.sendall(b"got " + connection.makefile("rb").read())
    connection.close()
"#;

const GUEST_POST_UNTIL_ANSWERED: &str =
    "until wget -qO- --post-data=hi http://127.0.0.1:8080/hello 2>/dev/null; do :; done";

const GUEST_WEBSOCKET_CLIENT: &str = r#"import socket
frame = b""
while not frame:
    connection = socket.create_connection(("127.0.0.1", 8080))
    connection.sendall(
        b"GET /exec HTTP/1.1\r\nHost: 127.0.0.1:8080\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        b"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    )
    answer = connection.makefile("rb")
    while answer.readline() != b"\r\n":
        pass
    connection.sendall(bytes([0x81, 0x85, 0x37, 0xFA, 0x21, 0x3D, 0x7F, 0x9F, 0x4D, 0x51, 0x58]))
    frame = answer.read()
print(frame[:2].hex(), frame[2:].decode())
"#;

pub async fn a_guest_s_http_request_is_answered_by_the_host<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();

    let relay = vm.get_capability::<NetworkRelay>().unwrap();
    let (requests, mut asked) = mpsc::unbounded_channel();
    let _route = relay.add(Route {
        matches: Match::Path("/".into()),
        to: Destination::Requests(requests),
    });
    let post = [
        "wget",
        "-qO-",
        "--post-data=hi",
        "http://127.0.0.1:8080/hello",
    ];
    let (posted, request) = tokio::join!(
        async {
            let id = guest_tools.shell(&post).await.unwrap().unwrap();
            run_to_exit(guest_tools, id, b"").await
        },
        async {
            let request = asked.recv().await.unwrap();
            relay.respond(request.id, 200, &[("content-type", "text/plain")]);
            relay.body(request.id, b"hello from the host");
            relay.end(request.id);
            request
        }
    );
    vm.kill().await;

    assert_eq!(
        (
            request.method.as_str(),
            request.path.as_str(),
            request.body.as_slice()
        ),
        ("POST", "/hello", b"hi".as_slice())
    );
    assert_eq!(posted, (b"hello from the host".to_vec(), 0));
}

pub async fn a_route_hands_a_guest_s_connection_to_its_stream<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();

    let relay = vm.get_capability::<NetworkRelay>().unwrap();
    let (streams, mut routed) = mpsc::unbounded_channel();
    let _route = relay.add(Route {
        matches: Match::Connect {
            host: HostPattern::Exact("example.com".into()),
            port: 443,
        },
        to: Destination::Streams(streams),
    });
    let connect = "printf 'CONNECT example.com:443 HTTP/1.1\\r\\n\\r\\nping' | nc 127.0.0.1 8080";
    let (connected, pinged) = tokio::join!(
        async {
            let id = guest_tools
                .shell(&["sh", "-c", connect])
                .await
                .unwrap()
                .unwrap();
            run_to_exit(guest_tools, id, b"").await
        },
        async {
            let mut stream = routed.recv().await.unwrap();
            let mut ping = [0; 4];
            stream.read_exact(&mut ping).await.unwrap();
            stream.write_all(b"pong").await.unwrap();
            stream.shutdown().await.unwrap();
            ping
        }
    );
    vm.kill().await;

    assert_eq!(&pinged, b"ping");
    assert_eq!(
        connected,
        (
            b"HTTP/1.1 200 Connection established\r\n\r\npong".to_vec(),
            0
        )
    );
}

pub async fn a_guest_s_websocket_is_answered_by_the_host<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();

    let relay = vm.get_capability::<NetworkRelay>().unwrap();
    let (streams, mut routed) = mpsc::unbounded_channel();
    let _route = relay.add(Route {
        matches: Match::Path("/exec".into()),
        to: Destination::Streams(streams),
    });
    let connect = ["python3", "-c", GUEST_WEBSOCKET_CLIENT];
    let (connected, received) = tokio::join!(
        async {
            let id = guest_tools.shell(&connect).await.unwrap().unwrap();
            run_to_exit(guest_tools, id, b"").await
        },
        async {
            let mut socket = accept_async(routed.recv().await.unwrap()).await.unwrap();
            let received = socket.next().await.unwrap().unwrap();
            socket.send(Message::text("hi")).await.unwrap();
            socket.get_mut().shutdown().await.unwrap();
            received
        }
    );
    vm.kill().await;

    assert_eq!(received, Message::text("Hello"));
    assert_eq!(connected, (b"8102 hi\n".to_vec(), 0));
}

pub async fn a_host_s_connection_reaches_a_server_in_the_guest<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();

    let start = [
        "sh",
        "-c",
        r#"python3 -c "$0" >/dev/null 2>&1"#,
        GUEST_SERVER,
    ];
    let id = guest_tools.shell(&start).await.unwrap().unwrap();
    let started = run_to_exit(guest_tools, id, b"").await;
    let mut stream = vm.get_capability::<NetworkRelay>().unwrap().connect(4500);
    stream.write_all(b"ping").await.unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    vm.kill().await;

    assert_eq!(started, (Vec::new(), 0));
    assert_eq!(answer, b"got ping");
}

pub async fn requests_open_at_a_checkpoint_are_answered_the_same_after_a_restore<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = D::create(specification.clone(), capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let relay = vm.get_capability::<NetworkRelay>().unwrap();
    let (requests, mut asked) = mpsc::unbounded_channel();
    let _requests = relay.add(Route {
        matches: Match::Path("/hello".into()),
        to: Destination::Requests(requests),
    });
    let (streams, mut routed) = mpsc::unbounded_channel();
    let _streams = relay.add(Route {
        matches: Match::Path("/exec".into()),
        to: Destination::Streams(streams),
    });
    let serve = [
        "sh",
        "-c",
        r#"python3 -c "$0" >/dev/null 2>&1"#,
        GUEST_SERVER_ANSWERING_AT_THE_END,
    ];
    let serve = guest_tools.shell(&serve).await.unwrap().unwrap();
    run_to_exit(guest_tools, serve, b"").await;

    // Requests: the guest's post, the guest's websocket and the host's connection are each open
    // when the domain is saved.
    let post = ["sh", "-c", GUEST_POST_UNTIL_ANSWERED];
    let post = guest_tools.shell(&post).await.unwrap().unwrap();
    let request = asked.recv().await.unwrap();
    let connect = ["python3", "-c", GUEST_WEBSOCKET_CLIENT];
    let connect = guest_tools.shell(&connect).await.unwrap().unwrap();
    let mut socket = accept_async(routed.recv().await.unwrap()).await.unwrap();
    let received = socket.next().await.unwrap().unwrap();
    let mut stream = relay.connect(4500);
    let mut ready = [0; 6];
    stream.read_exact(&mut ready).await.unwrap();
    stream.write_all(b"ping").await.unwrap();
    let save = vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    vm.resume(SystemTime::now()).await.unwrap();

    // Responses: each request is answered.
    relay.respond(request.id, 200, &[]);
    relay.body(request.id, b"hello from the host");
    relay.end(request.id);
    let posted = run_to_exit(guest_tools, post, b"").await;
    socket.send(Message::text("hi")).await.unwrap();
    socket.get_mut().shutdown().await.unwrap();
    let connected = run_to_exit(guest_tools, connect, b"").await;
    stream.shutdown().await.unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    vm.kill().await;

    // Requests: the restored guest makes its post and its websocket again, and the host makes its
    // connection again.
    let restored = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = D::restore(
        specification,
        capabilities,
        &save,
        "first",
        &file_store,
        restored.path(),
    )
    .await
    .unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let relay = vm.get_capability::<NetworkRelay>().unwrap();
    let (requests, mut asked) = mpsc::unbounded_channel();
    let _requests = relay.add(Route {
        matches: Match::Path("/hello".into()),
        to: Destination::Requests(requests),
    });
    let (streams, mut routed) = mpsc::unbounded_channel();
    let _streams = relay.add(Route {
        matches: Match::Path("/exec".into()),
        to: Destination::Streams(streams),
    });
    vm.resume(SystemTime::now()).await.unwrap();
    let request_again = asked.recv().await.unwrap();
    let mut socket = accept_async(routed.recv().await.unwrap()).await.unwrap();
    let received_again = socket.next().await.unwrap().unwrap();
    let mut stream = relay.connect(4500);
    stream.read_exact(&mut ready).await.unwrap();
    stream.write_all(b"ping").await.unwrap();

    // Responses: each request is answered as before.
    relay.respond(request_again.id, 200, &[]);
    relay.body(request_again.id, b"hello from the host");
    relay.end(request_again.id);
    let posted_again = run_to_exit(guest_tools, post, b"").await;
    socket.send(Message::text("hi")).await.unwrap();
    socket.get_mut().shutdown().await.unwrap();
    let connected_again = run_to_exit(guest_tools, connect, b"").await;
    stream.shutdown().await.unwrap();
    let mut answer_again = Vec::new();
    stream.read_to_end(&mut answer_again).await.unwrap();
    vm.kill().await;

    assert_eq!(
        (request.method, request.path, request.body),
        ("POST".into(), "/hello".into(), b"hi".to_vec())
    );
    assert_eq!(
        (request_again.method, request_again.path, request_again.body),
        ("POST".into(), "/hello".into(), b"hi".to_vec())
    );
    assert_eq!(posted, (b"hello from the host".to_vec(), 0));
    assert_eq!(posted_again, posted);
    assert_eq!(received, Message::text("Hello"));
    assert_eq!(received_again, received);
    assert_eq!(connected, (b"8102 hi\n".to_vec(), 0));
    assert_eq!(connected_again, connected);
    assert_eq!(answer, b"got ping");
    assert_eq!(answer_again, answer);
}
