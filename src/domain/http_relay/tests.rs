use std::time::SystemTime;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
};

use super::{
    super::{
        Domain,
        firecracker::{FirecrackerSpecification, FirecrackerVm},
        shell::{GuestCommand, GuestShell},
    },
    Destination, HostPattern, Match, Route,
};
use crate::testing;

#[tokio::test]
async fn a_guest_s_http_request_is_answered_by_the_host() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
        channels: Vec::new(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();

    let relay = vm.capabilities().http_relay().unwrap();
    let (requests, mut asked) = mpsc::unbounded_channel();
    let _route = relay.add(Route {
        matches: Match::Path("/".into()),
        to: Destination::Requests(requests),
    });
    let post = GuestCommand::new(&[
        "wget",
        "-qO-",
        "--post-data=hi",
        "http://127.0.0.1:8080/hello",
    ]);
    let (posted, request) =
        tokio::join!(async { vm.shell().lock().await.run(&post).await }, async {
            let request = asked.recv().await.unwrap();
            relay.respond(request.id, 200, &[("content-type", "text/plain")]);
            relay.body(request.id, b"hello from the host");
            relay.end(request.id);
            request
        });
    vm.kill().await;

    let posted = posted.unwrap();
    assert_eq!(
        (
            request.method.as_str(),
            request.path.as_str(),
            request.body.as_slice()
        ),
        ("POST", "/hello", b"hi".as_slice())
    );
    assert_eq!(
        (posted.output.as_str(), posted.exit_code),
        ("hello from the host", 0)
    );
}

#[tokio::test]
async fn a_route_hands_a_guest_s_connection_to_its_stream() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
        channels: Vec::new(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();

    let relay = vm.capabilities().http_relay().unwrap();
    let (streams, mut routed) = mpsc::unbounded_channel();
    let _route = relay.add(Route {
        matches: Match::Connect {
            host: HostPattern::Exact("example.com".into()),
            port: 443,
        },
        to: Destination::Streams(streams),
    });
    let connect = "printf 'CONNECT example.com:443 HTTP/1.1\\r\\n\\r\\nping' | nc 127.0.0.1 8080";
    let connect = GuestCommand::new(&["sh", "-c", connect]);
    let (connected, pinged) = tokio::join!(
        async { vm.shell().lock().await.run(&connect).await },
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

    let connected = connected.unwrap();
    assert_eq!(&pinged, b"ping");
    assert_eq!(
        (connected.output.as_str(), connected.exit_code),
        ("HTTP/1.1 200 Connection established\r\n\r\npong", 0)
    );
}
