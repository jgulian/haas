use std::time::SystemTime;

use futures_util::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::guest_tools::run_to_exit;
use crate::{FirecrackerSpecification, FirecrackerVm};
use domain::Domain;
use domain::capabilities::list::Capabilities;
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

const GUEST_WEBSOCKET_CLIENT: &str = r#"import socket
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

#[tokio::test]
async fn a_guest_s_http_request_is_answered_by_the_host() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = FirecrackerVm::create(specification, capabilities, scratch.path())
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

#[tokio::test]
async fn a_route_hands_a_guest_s_connection_to_its_stream() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = FirecrackerVm::create(specification, capabilities, scratch.path())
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

#[tokio::test]
async fn a_guest_s_websocket_is_answered_by_the_host() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = FirecrackerVm::create(specification, capabilities, scratch.path())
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

#[tokio::test]
async fn a_host_s_connection_reaches_a_server_in_the_guest() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    capabilities.add(NetworkRelay::new());
    let vm = FirecrackerVm::create(specification, capabilities, scratch.path())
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
