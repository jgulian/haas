use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::{Match, NetworkRelay, NetworkRelayConfig, Route};
use domain::{Domain, Fault};
use file_store::local::LocalFileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use guest_tools::{GuestTools, GuestToolsConfig};
use machine::{Machine, SessionInstance};
use qemu::{QemuSpecification, QemuVm};

const CLIENT_MACHINE: usize = 1;
const SERVER_MACHINE: usize = 2;
const SERVER_PORT: u16 = 4500;
const CLIENT_ADDRESS: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 2);
const SERVER_ADDRESS: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 3);

const GUEST_HTTP_SERVER: &str = r#"from http.server import BaseHTTPRequestHandler, HTTPServer
import os

FIFO = "/tmp/finish"
if os.path.exists(FIFO):
    os.unlink(FIFO)
os.mkfifo(FIFO)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/stream":
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(b"started\n")
            self.wfile.flush()
            with open(FIFO, "rb") as trigger:
                tail = trigger.read()
            self.wfile.write(tail)
            self.wfile.flush()
            return
        body = b"hello from server"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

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
    a_guest_talks_to_a_server_on_another_machine,
    checkpointed,
    a_connection_to_another_guest_s_address_survives_a_restore,
);

fn qemu_specification() -> QemuSpecification {
    let resources = qemu::Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };

    QemuSpecification::new(testing::alpine_qemu(), resources)
}

fn firecracker_specification() -> FirecrackerSpecification {
    let resources = firecracker::Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(1024).unwrap(),
    };

    FirecrackerSpecification::new(testing::alpine_firecracker(), resources)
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
    let (client_to_server_tx, client_to_server_rx) = checkpoint_queue::channel();
    let (server_to_client_tx, server_to_client_rx) = checkpoint_queue::channel();
    let (stop_client, stop_client_rx) = oneshot::channel();
    let (stop_server, stop_server_rx) = oneshot::channel();
    let (client_cp_tx, _client_cp_rx) = oneshot::channel();
    let (server_cp_tx, _server_cp_rx) = oneshot::channel();

    let running_client = client.clone();
    let client_task = tokio::spawn(async move {
        running_client
            .run(
                stop_client_rx,
                client_cp_tx,
                client_to_server_tx,
                server_to_client_rx,
            )
            .await
    });
    let running_server = server.clone();
    let server_task = tokio::spawn(async move {
        running_server
            .run(
                stop_server_rx,
                server_cp_tx,
                server_to_client_tx,
                client_to_server_rx,
            )
            .await
    });

    (stop_client, stop_server, client_task, server_task)
}

async fn run_in_guest<D: Domain>(machine: &Arc<Machine<D>>, argv: &[&str]) -> (i32, Vec<u8>) {
    let tools = machine.get_capability::<GuestTools>().await.unwrap();

    tools.run(argv, b"").await.unwrap()
}

async fn a_guest_talks_to_a_server_on_another_machine<D: Domain>(specification: D::Specification)
where
    D::Specification: Clone,
{
    let client_scratch = testing::scratch();
    let server_scratch = testing::scratch();
    let client = Arc::new(
        Machine::<D>::create(
            SessionInstance {
                session: 1,
                id: CLIENT_MACHINE,
            },
            specification.clone(),
            client_scratch.path(),
        )
        .await
        .unwrap(),
    );
    let server = Arc::new(
        Machine::<D>::create(
            SessionInstance {
                session: 1,
                id: SERVER_MACHINE,
            },
            specification,
            server_scratch.path(),
        )
        .await
        .unwrap(),
    );

    client
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    client
        .add_capability::<NetworkRelay>(
            NetworkRelayConfig {
                routes: vec![Route {
                    matches: Match::Path("/".into()),
                    machine: SERVER_MACHINE,
                    port: SERVER_PORT,
                }],
                ..NetworkRelayConfig::default()
            }
            .into(),
        )
        .await
        .unwrap();
    server
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    server
        .add_capability::<NetworkRelay>(NetworkRelayConfig::default().into())
        .await
        .unwrap();

    client.boot().await.unwrap();
    server.boot().await.unwrap();

    let (stop_client, stop_server, mut client_task, mut server_task) = start_pair(&client, &server);

    let started = run_in_guest(
        &server,
        &[
            "sh",
            "-c",
            r#"python3 -c "$0" </dev/null >/dev/null 2>&1"#,
            GUEST_HTTP_SERVER,
        ],
    )
    .await;
    assert_eq!(started, (0, Vec::new()));

    let response = tokio::select! {
        response = run_in_guest(
            &client,
            &["wget", "-qO-", "http://127.0.0.1:8080/hello"],
        ) => response,
        ended = &mut client_task => {
            let _ = stop_server.send(());
            let _ = server_task.await;
            client.shutdown(true).await.unwrap();
            server.shutdown(true).await.unwrap();
            ended.unwrap().unwrap();
            panic!("client machine stopped before wget finished");
        }
        ended = &mut server_task => {
            let _ = stop_client.send(());
            let _ = client_task.await;
            client.shutdown(true).await.unwrap();
            server.shutdown(true).await.unwrap();
            ended.unwrap().unwrap();
            panic!("server machine stopped before wget finished");
        }
    };

    let _ = stop_client.send(());
    let _ = stop_server.send(());
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
    client.shutdown(true).await.unwrap();
    server.shutdown(true).await.unwrap();

    assert_eq!(response, (0, b"hello from server".to_vec()));
}

async fn checkpointed<D: Domain>(specification: D::Specification)
where
    D::Specification: Clone,
{
    let store_scratch = testing::scratch();
    let file_store = LocalFileStore::open(store_scratch.path().join("file-store"));

    let client_scratch = testing::scratch();
    let server_scratch = testing::scratch();
    let client = Arc::new(
        Machine::<D>::create(
            SessionInstance {
                session: 1,
                id: CLIENT_MACHINE,
            },
            specification.clone(),
            client_scratch.path(),
        )
        .await
        .unwrap(),
    );
    let server = Arc::new(
        Machine::<D>::create(
            SessionInstance {
                session: 1,
                id: SERVER_MACHINE,
            },
            specification.clone(),
            server_scratch.path(),
        )
        .await
        .unwrap(),
    );

    client
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    client
        .add_capability::<NetworkRelay>(
            NetworkRelayConfig {
                routes: vec![Route {
                    matches: Match::Path("/".into()),
                    machine: SERVER_MACHINE,
                    port: SERVER_PORT,
                }],
                ..NetworkRelayConfig::default()
            }
            .into(),
        )
        .await
        .unwrap();
    server
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    server
        .add_capability::<NetworkRelay>(NetworkRelayConfig::default().into())
        .await
        .unwrap();

    client.boot().await.unwrap();
    server.boot().await.unwrap();

    let (stop_client, stop_server, client_task, server_task) = start_pair(&client, &server);

    // Start the streaming HTTP server and open a request that stays open after
    // receiving the first chunk ("started\n").
    assert_eq!(
        run_in_guest(
            &server,
            &[
                "sh",
                "-c",
                r#"python3 -c "$0" </dev/null >/dev/null 2>&1"#,
                GUEST_HTTP_SERVER,
            ],
        )
        .await,
        (0, Vec::new())
    );
    assert_eq!(
        run_in_guest(
            &client,
            &[
                "sh",
                "-c",
                r#"python3 -c "$0" "$1" </dev/null >/dev/null 2>&1"#,
                GUEST_STREAMING_CLIENT,
                "http://127.0.0.1:8080/stream",
            ],
        )
        .await,
        (0, Vec::new())
    );

    // Checkpoint and pause both machines while the HTTP response is still open.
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

    // Resume the original pair, tell the server to finish and close the HTTP
    // response, and verify the client receives the full body and clean close.
    client.resume().await.unwrap();
    server.resume().await.unwrap();
    let (stop_client, stop_server, client_task, server_task) = start_pair(&client, &server);

    assert_eq!(
        run_in_guest(&server, &["sh", "-c", "printf 'finished\\n' > /tmp/finish"]).await,
        (0, Vec::new())
    );
    let resumed_body = run_in_guest(&client, &["cat", "/tmp/done"]).await;

    let _ = stop_client.send(());
    let _ = stop_server.send(());
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
    client.shutdown(true).await.unwrap();
    server.shutdown(true).await.unwrap();

    // Restore both machines from the same checkpoint and verify the still-open HTTP
    // response closes cleanly on the restored pair too.
    let restored_client_scratch = testing::scratch();
    let restored_server_scratch = testing::scratch();
    let restored_client = Arc::new(
        Machine::<D>::restore(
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
        .unwrap(),
    );
    let restored_server = Arc::new(
        Machine::<D>::restore(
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
        .unwrap(),
    );
    restored_client
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    restored_client
        .add_capability::<NetworkRelay>(NetworkRelayConfig::default().into())
        .await
        .unwrap();
    restored_server
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    restored_server
        .add_capability::<NetworkRelay>(NetworkRelayConfig::default().into())
        .await
        .unwrap();

    restored_client.resume().await.unwrap();
    restored_server.resume().await.unwrap();
    let (stop_client, stop_server, client_task, server_task) =
        start_pair(&restored_client, &restored_server);

    assert_eq!(
        run_in_guest(
            &restored_server,
            &[
                "sh",
                "-c",
                "printf 'finished after restore\\n' > /tmp/finish"
            ],
        )
        .await,
        (0, Vec::new())
    );
    let restored_body = run_in_guest(&restored_client, &["cat", "/tmp/done"]).await;

    let _ = stop_client.send(());
    let _ = stop_server.send(());
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
    restored_client.shutdown(true).await.unwrap();
    restored_server.shutdown(true).await.unwrap();

    assert_eq!(resumed_body, (0, b"started\nfinished\n".to_vec()));
    assert_eq!(
        restored_body,
        (0, b"started\nfinished after restore\n".to_vec())
    );
}

async fn a_connection_to_another_guest_s_address_survives_a_restore<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let store_scratch = testing::scratch();
    let file_store = LocalFileStore::open(store_scratch.path().join("file-store"));
    let relay = NetworkRelayConfig {
        addresses: BTreeMap::from([
            (CLIENT_ADDRESS, CLIENT_MACHINE),
            (SERVER_ADDRESS, SERVER_MACHINE),
        ]),
        ..NetworkRelayConfig::default()
    };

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
            .add_capability::<GuestTools>(GuestToolsConfig.into())
            .await
            .unwrap();
        machine
            .add_capability::<NetworkRelay>(relay.clone().into())
            .await
            .unwrap();
    }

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
                r#"python3 -c "$0" </dev/null >/dev/null 2>&1"#,
                GUEST_HTTP_SERVER,
            ],
        )
        .await,
        (0, Vec::new())
    );
    assert_eq!(
        run_in_guest(
            &client,
            &[
                "sh",
                "-c",
                r#"python3 -c "$0" "$1" </dev/null >/dev/null 2>&1"#,
                GUEST_STREAMING_CLIENT,
                &format!("http://{SERVER_ADDRESS}:{SERVER_PORT}/stream"),
            ],
        )
        .await,
        (0, Vec::new())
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
    client.shutdown(true).await.unwrap();
    server.shutdown(true).await.unwrap();

    // The restored server finishes the response, which reaches the restored
    // client over the connection it had open.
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
            .add_capability::<GuestTools>(GuestToolsConfig.into())
            .await
            .unwrap();
        machine
            .add_capability::<NetworkRelay>(relay.clone().into())
            .await
            .unwrap();
    }

    let (restored_client, restored_server) = (Arc::new(restored_client), Arc::new(restored_server));
    restored_client.resume().await.unwrap();
    restored_server.resume().await.unwrap();
    let (stop_client, stop_server, client_task, server_task) =
        start_pair(&restored_client, &restored_server);
    assert_eq!(
        run_in_guest(
            &restored_server,
            &["sh", "-c", "printf 'finished\\n' > /tmp/finish"],
        )
        .await,
        (0, Vec::new())
    );
    let body = run_in_guest(&restored_client, &["cat", "/tmp/done"]).await;

    let _ = stop_client.send(());
    let _ = stop_server.send(());
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
    restored_client.shutdown(true).await.unwrap();
    restored_server.shutdown(true).await.unwrap();

    assert_eq!(body, (0, b"started\nfinished\n".to_vec()));
}
