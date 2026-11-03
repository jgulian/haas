use std::time::{Duration, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
};

use super::{
    super::{
        channel::ChannelName,
        http_relay::{Destination, HostPattern, HttpRelay, Match, Route},
        shell::GuestCommand,
    },
    FirecrackerVm,
    image::Image,
};
use crate::testing;

#[tokio::test]
async fn a_booted_vm_says_it_runs_over_its_api() {
    let scratch = testing::scratch();
    let image = Image::open(&testing::alpine_firecracker());
    let vm = FirecrackerVm::boot(&image, scratch.path(), &[])
        .await
        .unwrap();

    let info = vm.api.instance_info().await.unwrap();
    vm.kill().await;

    assert_eq!(info.state, "Running");
}

#[tokio::test]
async fn a_checkpoint_pauses_the_vm_until_it_resumes() {
    let scratch = testing::scratch();
    let image = Image::open(&testing::alpine_firecracker());
    let mut vm = FirecrackerVm::boot(&image, scratch.path(), &[])
        .await
        .unwrap();

    let save = vm.checkpoint().await.unwrap();
    let paused = vm.api.instance_info().await.unwrap();
    let at = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    vm.resume(at).await.unwrap();
    let clock = vm
        .shell
        .run(&GuestCommand::new(&["date", "+%s"]))
        .await
        .unwrap();
    let running = vm.api.instance_info().await.unwrap();
    vm.kill().await;

    assert_eq!(paused.state, "Paused");
    assert_eq!(running.state, "Running");
    assert!(save.snapshot.exists(), "The snapshot is saved");
    assert!(save.memory.exists(), "The memory is saved");
    let clock: u64 = clock.output.trim().parse().unwrap();
    assert!(
        (2_000_000_000..2_000_000_005).contains(&clock),
        "The guest's clock is set: {clock}"
    );
}

#[tokio::test]
async fn a_guest_program_and_the_host_send_each_other_a_message() {
    let scratch = testing::scratch();
    let image = Image::open(&testing::alpine_firecracker());
    let echo = ChannelName("echo".into());
    let mut vm = FirecrackerVm::boot(&image, scratch.path(), &[echo.clone()])
        .await
        .unwrap();

    let mut channel = vm.channel(echo);
    channel.send(&"hi");
    write_to_guest(&mut vm, &[("/tmp/echo.py", testing::ECHO)]).await;
    let start = GuestCommand::new(&["sh", "-c", "python3 /tmp/echo.py >/dev/null 2>&1 &"]);
    let started = vm.shell.run(&start).await.unwrap();
    let echoed: Value = channel.receive().await.unwrap();
    vm.kill().await;

    assert_eq!(started.exit_code, 0);
    assert_eq!(echoed, json!({"echo": "hi"}));
}

#[tokio::test]
async fn a_guest_s_http_request_is_answered_by_the_host() {
    let scratch = testing::scratch();
    let image = Image::open(&testing::alpine_firecracker());
    let mut vm = FirecrackerVm::boot(&image, scratch.path(), &[HttpRelay::channel()])
        .await
        .unwrap();

    let relay = start_relay(&mut vm).await;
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
    let (posted, request) = tokio::join!(vm.shell.run(&post), async {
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
    let image = Image::open(&testing::alpine_firecracker());
    let mut vm = FirecrackerVm::boot(&image, scratch.path(), &[HttpRelay::channel()])
        .await
        .unwrap();

    let relay = start_relay(&mut vm).await;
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
    let (connected, pinged) = tokio::join!(vm.shell.run(&connect), async {
        let mut stream = routed.recv().await.unwrap();
        let mut ping = [0; 4];
        stream.read_exact(&mut ping).await.unwrap();
        stream.write_all(b"pong").await.unwrap();
        stream.shutdown().await.unwrap();
        ping
    });
    vm.kill().await;

    let connected = connected.unwrap();
    assert_eq!(&pinged, b"ping");
    assert_eq!(
        (connected.output.as_str(), connected.exit_code),
        ("HTTP/1.1 200 Connection established\r\n\r\npong", 0)
    );
}

async fn start_relay(vm: &mut FirecrackerVm) -> HttpRelay {
    let program = include_str!("../http_relay/relay.py");
    write_to_guest(vm, &[("/tmp/relay.py", program)]).await;
    let start = GuestCommand::new(&["sh", "-c", "python3 /tmp/relay.py >/dev/null 2>&1"]);
    vm.shell.run_checked(&start).await.unwrap();

    HttpRelay::start(vm.channel(HttpRelay::channel()))
}

async fn write_to_guest(vm: &mut FirecrackerVm, programs: &[(&str, &str)]) {
    let channel = [("/tmp/channel.py", include_str!("../channel/channel.py"))];
    for (path, contents) in channel.iter().chain(programs) {
        let write =
            GuestCommand::new(&["sh", "-c", r#"cat > "$0""#, path]).stdin(contents.as_bytes());
        vm.shell.run_checked(&write).await.unwrap();
    }
}
