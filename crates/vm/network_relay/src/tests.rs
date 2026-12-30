use std::net::Ipv4Addr;
use std::num::{NonZeroU16, NonZeroU32};
use std::path::Path;
use std::sync::Arc;

use axum::Router;
use axum::http::HeaderMap;
use axum::routing::get;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::{NetworkRelay, NetworkRelayConfig, Route, RouteCheckpoint};
use domain::{Domain, Fault};
use file_store::local::LocalFileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use machine::{
    Machine, SessionInstance, TestingCapability, TestingCapabilityConfig, TestingCoordinator,
};
use qemu::{QemuSpecification, QemuVm};
use sandbox::{SandboxSpecification, SandboxVm};

const CLIENT_MACHINE: usize = 1;
const SERVER_MACHINE: usize = 2;
const SERVER_PORT: u16 = 4500;
/// The server's address on the session's network, which comes from its
/// instance ID.
const SERVER_ADDRESS: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 2);

const GUEST_HTTP_SERVER: &str = r#"from http.server import BaseHTTPRequestHandler, HTTPServer
import os

FIFO = "/tmp/finish"
if os.path.exists(FIFO):
    os.unlink(FIFO)
os.mkfifo(FIFO)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"started\n")
        self.wfile.flush()
        with open(FIFO, "rb") as trigger:
            tail = trigger.read()
        self.wfile.write(tail)
        self.wfile.flush()

    def log_message(self, *args):
        pass

server = HTTPServer(("0.0.0.0", 4500), Handler)
if os.fork():
    os._exit(0)
server.serve_forever()
"#;

const GUEST_STREAMING_CLIENT: &str = r#"import os, sys, urllib.request

DONE = "/tmp/done"
if os.path.exists(DONE):
    os.unlink(DONE)
os.mkfifo(DONE)

loaded, loading = os.pipe()
if os.fork():
    os.close(loading)
    os._exit(0 if os.read(loaded, 1) else 1)
os.close(loaded)
os.setsid()

response = urllib.request.urlopen(sys.argv[1])
first = response.readline()
assert first == b"started\n", first
os.write(loading, b"\n")
os.close(loading)

rest = response.read()
response.close()
with open(DONE, "wb") as out:
    out.write(first + rest)
"#;

/// Sends one request to the gateway and writes what comes of it, on the
/// connection it sent it on, to `/tmp/done`.
const GUEST_GATEWAY_CLIENT: &str = r#"import http.client, os

DONE = "/tmp/done"
os.mkfifo(DONE)
if os.fork():
    os._exit(0)
os.setsid()

connection = http.client.HTTPConnection("10.0.1.1", timeout=10)
connection.request("GET", "/model")
try:
    response = connection.getresponse()
    outcome = f"{response.status} {response.read().decode()}"
except OSError as error:
    outcome = f"{type(error).__name__}: {error}"
with open(DONE, "w") as out:
    out.write(outcome)
"#;

/// Greets whoever connects to it by the name they send, once. It's listening
/// when the command that starts it is done.
const GUEST_GREETER: &str = r#"import os, socket

server = socket.create_server(("0.0.0.0", 4500))
if os.fork():
    os._exit(0)
os.setsid()

connection, _ = server.accept()
name = connection.makefile().readline().strip()
connection.sendall(f"hello {name}\n".encode())
"#;

macro_rules! define_vm_tests {
    ($($test:ident),* $(,)?) => {
        mod qemu_vm {
            use super::*;
            $(
                #[tokio::test]
                #[cfg_attr(
                    not(feature = "qemu"),
                    ignore = "needs QEMU, run with --features qemu"
                )]
                async fn $test() {
                    super::$test::<QemuVm>(qemu_specification()).await;
                }
            )*
        }

        mod firecracker_vm {
            use super::*;
            $(
                #[tokio::test]
                #[cfg_attr(
                    not(feature = "firecracker"),
                    ignore = "needs Firecracker, run with --features firecracker"
                )]
                async fn $test() {
                    super::$test::<FirecrackerVm>(firecracker_specification()).await;
                }
            )*
        }
    };
}

define_vm_tests!(
    a_connection_to_another_guest_s_address_survives_a_restore,
    a_guest_s_connection_to_the_gateway_survives_a_restore,
    a_guest_reaches_only_the_hosts_on_its_allow_list,
    a_guest_without_allowed_hosts_reaches_only_the_gateway,
    the_host_connects_to_a_service_in_the_guest,
);

/// This needs root, cgroup v2, loop mounts and CRIU, so run it only on a
/// disposable worker.
mod sandbox_vm {
    use super::*;

    #[tokio::test]
    #[ignore = "needs a disposable CRIU worker"]
    async fn a_connection_to_another_guest_s_address_survives_a_restore() {
        let specification = SandboxSpecification {
            image: testing::alpine(),
            disk_gib: NonZeroU32::MIN,
        };

        super::a_connection_to_another_guest_s_address_survives_a_restore::<SandboxVm>(
            specification,
        )
        .await;
    }
}

fn qemu_specification() -> QemuSpecification {
    let resources = qemu::Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };

    QemuSpecification::new(testing::alpine(), resources)
}

fn firecracker_specification() -> FirecrackerSpecification {
    let resources = firecracker::Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(1024).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };

    FirecrackerSpecification::new(testing::alpine(), resources)
}

fn start_pair<D: Domain>(
    client: &Arc<Machine<D>>,
    server: &Arc<Machine<D>>,
) -> (
    oneshot::Sender<()>,
    oneshot::Sender<()>,
    JoinHandle<Result<(), Fault>>,
    JoinHandle<Result<(), Fault>>,
) {
    let (mut client_coordinator, mut server_coordinator) = TestingCoordinator::pair();
    let (stop_client, stop_client_rx) = oneshot::channel();
    let (stop_server, stop_server_rx) = oneshot::channel();

    let running_client = client.clone();
    let client_task = tokio::spawn(async move {
        running_client
            .run(stop_client_rx, &mut client_coordinator)
            .await
    });
    let running_server = server.clone();
    let server_task = tokio::spawn(async move {
        running_server
            .run(stop_server_rx, &mut server_coordinator)
            .await
    });

    (stop_client, stop_server, client_task, server_task)
}

/// Writes `script` to `path` on the drive of a machine that's off, since the
/// console's command lines can't hold one.
fn write_script<D: Domain>(machine: &Machine<D>, path: &str, script: &str) {
    let mut drive = machine.control::<TestingCapability>().drive().unwrap();

    drive.write(Path::new(path), script.as_bytes()).unwrap();
}

async fn run_in_guest<D: Domain>(machine: &Arc<Machine<D>>, argv: &[&str]) -> (i32, String) {
    let testing = machine.get_capability::<TestingCapability>().await.unwrap();

    testing.run_in_guest(argv).await
}

async fn a_connection_to_another_guest_s_address_survives_a_restore<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let store_scratch = testing::scratch();
    let file_store = LocalFileStore::open(store_scratch.path().join("file-store"));

    let client_scratch = testing::scratch();
    let server_scratch = testing::scratch();
    let client = Machine::<D>::create(
        SessionInstance {
            session: 1,
            id: CLIENT_MACHINE,
        },
        specification.clone(),
        client_scratch.path(),
    )
    .await
    .unwrap();
    let server = Machine::<D>::create(
        SessionInstance {
            session: 1,
            id: SERVER_MACHINE,
        },
        specification.clone(),
        server_scratch.path(),
    )
    .await
    .unwrap();
    for machine in [&client, &server] {
        machine
            .add_capability::<TestingCapability>(TestingCapabilityConfig.into())
            .await
            .unwrap();
        machine
            .add_capability::<NetworkRelay>(NetworkRelayConfig::default().into())
            .await
            .unwrap();
    }

    write_script(&server, "/root/server.py", GUEST_HTTP_SERVER);
    write_script(&client, "/root/client.py", GUEST_STREAMING_CLIENT);

    let (client, server) = (Arc::new(client), Arc::new(server));
    client.boot().await.unwrap();
    server.boot().await.unwrap();
    let (stop_client, stop_server, client_task, server_task) = start_pair(&client, &server);

    // The client reads the first chunk of a response that stays open.
    assert_eq!(
        run_in_guest(
            &server,
            &[
                "sh",
                "-c",
                "python3 /root/server.py </dev/null >/dev/null 2>&1"
            ],
        )
        .await,
        (0, String::new())
    );
    assert_eq!(
        run_in_guest(
            &client,
            &[
                "sh",
                "-c",
                r#"python3 /root/client.py "$0" </dev/null >/dev/null 2>&1"#,
                &format!("http://{SERVER_ADDRESS}:{SERVER_PORT}/stream"),
            ],
        )
        .await,
        (0, String::new())
    );

    let _ = stop_client.send(());
    let _ = stop_server.send(());
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
    let client_save = client
        .checkpoint_and_pause("client", &file_store)
        .await
        .unwrap();
    let server_save = server
        .checkpoint_and_pause("server", &file_store)
        .await
        .unwrap();
    let resumed = finish_response(client, server, "resumed").await;

    let restored_client_scratch = testing::scratch();
    let restored_server_scratch = testing::scratch();
    let restored_client = Machine::<D>::restore(
        SessionInstance {
            session: 1,
            id: CLIENT_MACHINE,
        },
        specification.clone(),
        &client_save,
        "client",
        &file_store,
        restored_client_scratch.path(),
    )
    .await
    .unwrap();
    let restored_server = Machine::<D>::restore(
        SessionInstance {
            session: 1,
            id: SERVER_MACHINE,
        },
        specification,
        &server_save,
        "server",
        &file_store,
        restored_server_scratch.path(),
    )
    .await
    .unwrap();
    for machine in [&restored_client, &restored_server] {
        machine
            .add_capability::<TestingCapability>(TestingCapabilityConfig.into())
            .await
            .unwrap();
        machine
            .add_capability::<NetworkRelay>(NetworkRelayConfig::default().into())
            .await
            .unwrap();
    }

    let restored = finish_response(
        Arc::new(restored_client),
        Arc::new(restored_server),
        "restored",
    )
    .await;

    assert_eq!(resumed, (0, "started\nresumed\n".to_owned()));
    assert_eq!(restored, (0, "started\nrestored\n".to_owned()));
}

/// Resumes both machines, has the server finish the response on the connection
/// that was open at the checkpoint, and gives what the client got.
async fn finish_response<D: Domain>(
    client: Arc<Machine<D>>,
    server: Arc<Machine<D>>,
    suffix: &str,
) -> (i32, String) {
    client.resume().await.unwrap();
    server.resume().await.unwrap();
    let (stop_client, stop_server, client_task, server_task) = start_pair(&client, &server);
    assert_eq!(
        run_in_guest(
            &server,
            &["sh", "-c", r#"printf '%s\n' "$0" > /tmp/finish"#, suffix],
        )
        .await,
        (0, String::new())
    );
    let body = run_in_guest(&client, &["cat", "/tmp/done"]).await;

    let _ = stop_client.send(());
    let _ = stop_server.send(());
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
    client.shutdown(true).await.unwrap();
    server.shutdown(true).await.unwrap();

    body
}

/// Runs `machine`, which has no peers, until the sender it gives is used.
fn start_alone<D: Domain>(
    machine: &Arc<Machine<D>>,
) -> (oneshot::Sender<()>, JoinHandle<Result<(), Fault>>) {
    let (mut coordinator, _peer) = TestingCoordinator::pair();
    let (stop, stopped) = oneshot::channel();
    let running = Arc::clone(machine);
    let run = tokio::spawn(async move { running.run(stopped, &mut coordinator).await });

    (stop, run)
}

async fn a_guest_s_connection_to_the_gateway_survives_a_restore<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    // The server says when it gets a request, and answers once it's told to.
    let (received, mut requests) = mpsc::unbounded_channel();
    let (answer, answering) = watch::channel(false);
    let app = Router::new().route(
        "/model",
        get(move |headers: HeaderMap| {
            let _ = received.send(headers["idempotency-key"].clone());
            let mut answering = answering.clone();
            async move {
                let _ = answering.wait_for(|answer| *answer).await;
                "answered"
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let config = NetworkRelayConfig {
        routes: vec![Route {
            path_prefix: "/model".to_owned(),
            url: format!("http://{address}/model"),
            credentials: None,
            checkpoint: RouteCheckpoint::Never,
        }],
        ..NetworkRelayConfig::default()
    };

    let store_scratch = testing::scratch();
    let file_store = LocalFileStore::open(store_scratch.path().join("file-store"));
    let scratch = testing::scratch();
    let instance = SessionInstance {
        session: 1,
        id: CLIENT_MACHINE,
    };
    let machine = Machine::<D>::create(instance, specification.clone(), scratch.path())
        .await
        .unwrap();
    machine
        .add_capability::<TestingCapability>(TestingCapabilityConfig.into())
        .await
        .unwrap();
    machine
        .add_capability::<NetworkRelay>(config.clone().into())
        .await
        .unwrap();
    write_script(&machine, "/root/client.py", GUEST_GATEWAY_CLIENT);
    let machine = Arc::new(machine);
    machine.boot().await.unwrap();
    let (stop, run) = start_alone(&machine);
    assert_eq!(
        run_in_guest(
            &machine,
            &[
                "sh",
                "-c",
                "python3 /root/client.py </dev/null >/dev/null 2>&1"
            ],
        )
        .await,
        (0, String::new())
    );
    let sent = requests.recv().await.unwrap();

    // The guest waits for its reply while the machine is saved and restored.
    let _ = stop.send(());
    run.await.unwrap().unwrap();
    let save = machine
        .checkpoint_and_pause("machine", &file_store)
        .await
        .unwrap();
    machine.shutdown(true).await.unwrap();
    drop(machine);
    let restored_scratch = testing::scratch();
    let restored = Machine::<D>::restore(
        instance,
        specification,
        &save,
        "machine",
        &file_store,
        restored_scratch.path(),
    )
    .await
    .unwrap();
    restored
        .add_capability::<TestingCapability>(TestingCapabilityConfig.into())
        .await
        .unwrap();
    restored
        .add_capability::<NetworkRelay>(config.into())
        .await
        .unwrap();
    let restored = Arc::new(restored);
    restored.resume().await.unwrap();
    let (stop, run) = start_alone(&restored);

    let sent_again = requests.recv().await.unwrap();
    answer.send(true).unwrap();
    let outcome = run_in_guest(&restored, &["cat", "/tmp/done"]).await;

    let _ = stop.send(());
    run.await.unwrap().unwrap();
    restored.shutdown(true).await.unwrap();
    server.abort();

    assert_eq!(sent_again, sent);
    assert_eq!(outcome, (0, "200 answered".to_owned()));
}

/// Boots a guest on its own in `directory`, whose relay has `config`, with
/// `script` at `/root/script.py`.
async fn boot_alone<D: Domain>(
    specification: D::Specification,
    config: NetworkRelayConfig,
    script: &str,
    directory: &Path,
) -> Arc<Machine<D>> {
    let machine = Machine::<D>::create(
        SessionInstance {
            session: 1,
            id: CLIENT_MACHINE,
        },
        specification,
        directory,
    )
    .await
    .unwrap();
    machine
        .add_capability::<TestingCapability>(TestingCapabilityConfig.into())
        .await
        .unwrap();
    machine
        .add_capability::<NetworkRelay>(config.into())
        .await
        .unwrap();
    write_script(&machine, "/root/script.py", script);
    machine.boot().await.unwrap();

    Arc::new(machine)
}

/// Runs `script` with Python in a guest on its own whose relay has `config`,
/// and gives its exit code and output.
async fn run_python_alone<D: Domain>(
    specification: D::Specification,
    config: NetworkRelayConfig,
    script: &str,
) -> (i32, String) {
    let scratch = testing::scratch();
    let machine = boot_alone::<D>(specification, config, script, scratch.path()).await;
    let (stop, run) = start_alone(&machine);

    let output = run_in_guest(&machine, &["python3", "/root/script.py"]).await;

    let _ = stop.send(());
    run.await.unwrap().unwrap();

    output
}

async fn a_guest_reaches_only_the_hosts_on_its_allow_list<D: Domain>(
    specification: D::Specification,
) {
    let config = NetworkRelayConfig {
        allowed_hosts: vec!["example.com".to_owned()],
        ..NetworkRelayConfig::default()
    };

    // The guest fetches example.com's page over HTTPS. It can't look
    // example.org up, nor have a request for example.org carried, even to an
    // address of example.com.
    let fetch = r#"import socket, urllib.request
response = urllib.request.urlopen("https://example.com/")
print(response.status, response.reason)
try:
    socket.gethostbyname("example.org")
except socket.gaierror:
    print("lookup refused")
connection = socket.create_connection((socket.gethostbyname("example.com"), 80))
connection.sendall(b"GET / HTTP/1.1\r\nHost: example.org\r\n\r\n")
try:
    connection.recv(1)
except ConnectionResetError:
    print("request reset")"#;
    assert_eq!(
        run_python_alone::<D>(specification, config, fetch).await,
        (0, "200 OK\nlookup refused\nrequest reset\n".to_owned())
    );
}

async fn a_guest_without_allowed_hosts_reaches_only_the_gateway<D: Domain>(
    specification: D::Specification,
) {
    let connect = r#"import errno, socket
socket.create_connection(("10.0.1.1", 80), timeout=5)
print("gateway connected")
try:
    socket.create_connection(("1.1.1.1", 80), timeout=5)
except OSError as error:
    print(errno.errorcode[error.errno])"#;
    assert_eq!(
        run_python_alone::<D>(specification, NetworkRelayConfig::default(), connect).await,
        (0, "gateway connected\nENETUNREACH\n".to_owned())
    );
}

async fn the_host_connects_to_a_service_in_the_guest<D: Domain>(specification: D::Specification) {
    let scratch = testing::scratch();
    let machine = boot_alone::<D>(
        specification,
        NetworkRelayConfig::default(),
        GUEST_GREETER,
        scratch.path(),
    )
    .await;
    let (stop, run) = start_alone(&machine);
    assert_eq!(
        run_in_guest(
            &machine,
            &[
                "sh",
                "-c",
                "python3 /root/script.py </dev/null >/dev/null 2>&1"
            ],
        )
        .await,
        (0, String::new())
    );

    let relay = machine.get_capability::<NetworkRelay>().await.unwrap();
    let mut connection = relay.connect(SERVER_PORT).await.unwrap();
    connection.write_all(b"haas\n").await.unwrap();
    let mut greeting = String::new();
    connection.read_to_string(&mut greeting).await.unwrap();

    let _ = stop.send(());
    run.await.unwrap().unwrap();

    assert_eq!(greeting, "hello haas\n");
}
