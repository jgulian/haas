use base64::{Engine, engine::general_purpose::STANDARD};
use clap::{Parser, ValueEnum};
use haas::{
    database::{
        Commit, Consistency, Database, EventId, Resources, Signal, Target, ThreadId, WorkspaceId,
        WorkspaceState,
    },
    file_store::{FileStore, LocalFileStore, ObjectKey},
    harness::contract::{Request, Response},
    tools::{
        AfterExit, CommandResult, CommandTime, FileError, OperationRequest, ShellRequest,
        WorkspaceRequest, WorkspaceResult, WorkspaceTool, WriteStdinRequest,
    },
    workspace::{
        self, WorkspaceArgs,
        capabilities::{CapabilityHandles, CapabilityProvider, NetworkManager},
        qemu::{
            Accelerator, Base, ImageMetadata, Manifest, Qemu, Recipe, SnapshotPurpose, VmImage,
            VmImageCache,
        },
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    ffi::OsString,
    net::Ipv4Addr,
    num::{NonZeroU16, NonZeroU32},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
#[path = "support/postgres.rs"]
mod postgres;
#[path = "support/database.rs"]
mod shared;

use postgres::ScratchDatabase;
use shared::workspace_thread;
use tokio::{
    net::{TcpListener, UdpSocket},
    runtime::Runtime,
};

#[tokio::test]
#[ignore = "requires QEMU"]
async fn startup_requires_an_existing_directory_without_a_runtime() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let runtime = root.path().join("runtime");
    std::fs::create_dir(&runtime)?;
    std::fs::write(runtime.join("keep"), b"retained")?;
    let (image, _) = image().await?;
    let builder = Qemu::builder(&image.disk);
    let kind = |error: anyhow::Error| error.downcast_ref::<std::io::Error>().map(|e| e.kind());

    // Directory validation happens before invoking qemu-img or starting QEMU.
    let existing = builder
        .clone()
        .spawn(
            None,
            root.path(),
            1,
            &capability_provider().await?,
            &CapabilityHandles::default(),
        )
        .await
        .err()
        .expect("an existing runtime is refused");
    assert_eq!(kind(existing), Some(std::io::ErrorKind::AlreadyExists));
    assert_eq!(std::fs::read(runtime.join("keep"))?, b"retained");
    let entries: Vec<_> = std::fs::read_dir(root.path())?
        .map(|entry| Ok(entry?.file_name()))
        .collect::<std::io::Result<_>>()?;
    assert_eq!(entries, ["runtime"]);
    let missing = builder
        .spawn(
            None,
            &root.path().join("missing"),
            1,
            &capability_provider().await?,
            &CapabilityHandles::default(),
        )
        .await
        .err()
        .expect("a missing directory is refused");
    assert_eq!(kind(missing), Some(std::io::ErrorKind::NotFound));
    assert!(!root.path().join("missing").exists());

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU"]
async fn socket_network_guest_round_trip_and_restore() -> anyhow::Result<()> {
    /// Checks that the guest resolves the relay's gateway to the relay's MAC address.
    async fn reach_gateway(vm: &Qemu, root: &str) -> anyhow::Result<()> {
        let output = tokio::time::timeout(
            Duration::from_secs(15),
            vm.guest().exec(&format!(
                "{DATA_NIC}; {root} -n ip neigh flush dev $data; \
                 ping -c 1 -W 2 192.0.2.1 >/dev/null 2>&1; ip neigh show 192.0.2.1 dev $data"
            )),
        )
        .await??;
        assert!(output.success(), "{}", output.stderr);
        assert!(
            output.stdout.contains("02:00:00:00:00:01"),
            "{}",
            output.stdout
        );

        Ok(())
    }

    let root = tempfile::tempdir()?;
    let (image, metadata) = image().await?;
    let directory = vm_directory(root.path(), "vm")?;
    let capability_provider = capability_provider().await?;
    let mut vm = boot(&image, &directory, SMALL, &capability_provider).await?;
    let boot = tokio::time::timeout(
        // The test takes about 30 seconds.
        Duration::from_secs(80),
        vm.guest().exec(&format!(
            "while [ ! -f /var/lib/cloud/instance/boot-finished ]; do sleep 1; done; \
             {DATA_NIC}; ip -4 addr show dev $data | grep -q '192.0.2.2/24'"
        )),
    )
    .await??;
    anyhow::ensure!(
        boot.success(),
        "Guest image must configure the relay NIC at boot: {}",
        boot.stderr
    );
    reach_gateway(&vm, &metadata.root).await?;
    vm.snapshot(
        "saves/persisted",
        SnapshotPurpose::Checkpoint,
        &capability_provider,
    )
    .await;
    reach_gateway(&vm, &metadata.root).await?;

    let manifest = vm
        .snapshot(
            "saves/hibernated",
            SnapshotPurpose::Hibernate,
            &capability_provider,
        )
        .await;
    vm.kill().await?;
    let mut restored = Qemu::restore(
        manifest,
        &directory,
        2,
        &capability_provider,
        &CapabilityHandles::default(),
    )
    .await?;
    restored.wait_until_ready(&capability_provider).await?;
    reach_gateway(&restored, &metadata.root).await?;
    restored.kill().await?;

    Ok(())
}

/// A listener on the host's own address toward `route`, in the IP version of `route`: the
/// address a guest would dial to reach a service the host serves on all its addresses.
async fn listen_on_host_address(route: &str) -> anyhow::Result<TcpListener> {
    let unspecified = if route.starts_with('[') {
        "[::]:0"
    } else {
        "0.0.0.0:0"
    };
    let probe = UdpSocket::bind(unspecified).await?;
    probe.connect(route).await?;

    Ok(TcpListener::bind((probe.local_addr()?.ip(), 0)).await?)
}

// Disabled because it is flaky: the guest's connection to the host's own address is sometimes
// reset while connecting, before the script's handler, so it never prints "reset". Requires
// QEMU and host IPv6 once it runs again.
#[expect(dead_code, reason = "Disabled while flaky")]
async fn socket_network_refuses_the_host() -> anyhow::Result<()> {
    let listeners = [
        listen_on_host_address("192.0.2.1:80").await?,
        listen_on_host_address("[2001:db8::1]:80").await?,
    ];
    let root = tempfile::tempdir()?;
    let (image, _) = image().await?;
    let vm = boot(
        &image,
        &vm_directory(root.path(), "vm")?,
        SMALL,
        &capability_provider().await?,
    )
    .await?;
    // Wait for cloud-init to finish booting.
    // The test takes about 20 seconds.
    let booted = tokio::time::timeout(
        Duration::from_secs(55),
        vm.guest()
            .exec("while [ ! -f /var/lib/cloud/instance/boot-finished ]; do sleep 1; done"),
    )
    .await??;
    anyhow::ensure!(booted.success(), "{}", booted.stderr);
    let routes = vm
        .guest()
        .exec("ip -4 route get 198.51.100.10; ip -6 route get 2001:db8::10")
        .await?;
    anyhow::ensure!(routes.success(), "{}", routes.stderr);
    let lines: Vec<_> = routes
        .stdout
        .lines()
        .filter(|line| !line.trim_start().starts_with("cache"))
        .collect();
    assert!(lines[0].contains("src 192.0.2.2"), "{}", routes.stdout);
    assert!(lines[1].contains("src fd00::2"), "{}", routes.stdout);

    // The relay answers DNS, and the guest's resolver asks it.
    let dns = vm
        .guest()
        .exec(&format!(
            "{} && python3 -c 'import socket; socket.getaddrinfo(\"example.com\", 80)'",
            dns_query("192.0.2.1")
        ))
        .await?;
    anyhow::ensure!(
        dns.success(),
        "DNS through the relay failed: {} {}",
        dns.stdout,
        dns.stderr
    );

    // The relay reaches none of the host's own addresses. It completes the guest's handshake
    // before it decides, so the guest sees its connection reset rather than refused.
    for listener in &listeners {
        let address = listener.local_addr()?;
        let (host, port) = (address.ip(), address.port());
        let escape = vm
            .guest()
            .exec(&format!(
                "python3 -c 'import socket\n\
                 connection = socket.create_connection((\"{host}\", {port}), 5)\n\
                 try:\n    print(connection.recv(1))\n\
                 except ConnectionResetError:\n    print(\"reset\")'"
            ))
            .await?;
        assert_eq!(
            (escape.stdout.as_str(), escape.stderr.as_str()),
            ("reset\n", ""),
            "{address}"
        );
        // A fixed wait, to show that no connection arrives.
        assert!(
            tokio::time::timeout(Duration::from_secs(1), listener.accept())
                .await
                .is_err(),
            "The guest reached the host's address {address} through the relay"
        );
    }
    vm.kill().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU"]
async fn boots_with_a_runtime_directory_path_longer_than_a_unix_socket_path() -> anyhow::Result<()>
{
    let root = tempfile::tempdir()?;
    let (image, _) = image().await?;
    let long_name = "runtime-directory-padding-".to_string() + &"x".repeat(100);
    let directory = vm_directory(root.path(), &long_name)?;
    assert!(directory.join("runtime/qmp.sock").as_os_str().len() > 108);

    let mut vm = boot(&image, &directory, SMALL, &capability_provider().await?).await?;
    assert!(vm.guest().exec("true").await?.success());
    vm.snapshot(
        "saves/persisted",
        SnapshotPurpose::Checkpoint,
        &capability_provider().await?,
    )
    .await;
    vm.kill().await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU"]
async fn the_guest_clock_is_current_after_a_save_and_a_restore() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let (image, _) = image().await?;
    let directory = vm_directory(root.path(), "vm")?;
    let mut vm = boot(&image, &directory, SMALL, &capability_provider().await?).await?;

    // The guest boots from the host's clock, at the RTC's one-second resolution.
    let skew = clock_skew(&vm).await?;
    anyhow::ensure!(
        skew < Duration::from_secs(2),
        "after boot the guest clock is {skew:?} off"
    );

    // The VM's cgroup has measured the boot.
    let booted = vm.usage()?;
    anyhow::ensure!(
        booted.cpu_ms > 0 && booted.memory_peak_bytes > 0,
        "a booted VM used nothing: {booted:?}"
    );

    // A save pauses the guest while it captures memory.
    vm.snapshot(
        "saves/persisted",
        SnapshotPurpose::Checkpoint,
        &capability_provider().await?,
    )
    .await;
    let skew = clock_skew(&vm).await?;
    anyhow::ensure!(
        skew < Duration::from_secs(2),
        "after a save the guest clock is {skew:?} off"
    );

    // A restore resumes the guest long after the save captured its clock.
    let before = guest_monotonic(&vm).await?;
    let manifest = vm
        .snapshot(
            "saves/hibernated",
            SnapshotPurpose::Hibernate,
            &capability_provider().await?,
        )
        .await;
    vm.kill().await?;
    let saved_for = Duration::from_secs(3);
    tokio::time::sleep(saved_for).await;
    let restored = Qemu::restore(
        manifest,
        &directory,
        2,
        &capability_provider().await?,
        &CapabilityHandles::default(),
    )
    .await?;
    let skew = clock_skew(&restored).await?;
    anyhow::ensure!(
        skew < Duration::from_secs(2),
        "after a restore the guest clock is {skew:?} off"
    );

    // A restored VM is a new QEMU process, measured from zero.
    let restored_usage = restored.usage()?;
    anyhow::ensure!(
        restored_usage.cpu_ms < booted.cpu_ms,
        "the restored VM's usage {restored_usage:?} carried over from {booted:?}"
    );

    // The monotonic clock, which command time is measured on, skips the time spent saved.
    let elapsed = guest_monotonic(&restored).await? - before;
    anyhow::ensure!(
        elapsed < saved_for,
        "the guest's monotonic clock advanced {elapsed:?} across a {saved_for:?} save"
    );
    restored.kill().await?;

    Ok(())
}

/// A guest program for the relay test: it sends `GUEST_MESSAGES` large messages on the
/// `relay` channel while receiving the host's until `done`, then reports which it received
/// and whether each came whole.
const RELAY_PROGRAM: &str = r#"
import sys, threading
sys.path.insert(0, "/usr/local/lib/haas")
from channel import Channel
channel = Channel.connect("relay")
def send():
    for n in range(1, 41):
        channel.send({"n": n, "data": "g" * 300000})
sender = threading.Thread(target=send)
sender.start()
received = []
whole = True
while True:
    message = channel.receive()
    if message.get("done"):
        break
    received.append(message["n"])
    whole = whole and message["data"] == "h" * 300000
sender.join()
channel.send({"received": received, "whole": whole})
"#;

const GUEST_MESSAGES: u64 = 40;
const HOST_MESSAGES: u64 = 40;

/// A relay message's number, if it came whole.
fn relay_number(message: &Value) -> Option<u64> {
    let whole = message["data"]
        .as_str()
        .is_some_and(|data| data == "g".repeat(300_000));
    message["n"].as_u64().filter(|_| whole)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires QEMU"]
async fn channel_messages_cross_a_checkpoint_once_whole_and_in_order() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let (image, _) = image().await?;
    let directory = vm_directory(root.path(), "vm")?;
    let mut vm = boot(&image, &directory, SMALL, &capability_provider().await?).await?;
    let mut relay = vm.channel("relay");
    let started = vm
        .guest()
        .exec(&format!(
            "setsid python3 -B -c '{RELAY_PROGRAM}' </dev/null >/dev/null 2>&1 &"
        ))
        .await?;
    anyhow::ensure!(started.success(), "the relay program didn't start");

    // Both sides stream lines of 300 KB, more than the window holds, while the checkpoint
    // stops the guest, so messages are in flight, some partly written, both ways.
    let sender = relay.sender();
    let sending = tokio::spawn(async move {
        for n in 1..=HOST_MESSAGES {
            sender
                .send(&json!({ "n": n, "data": "h".repeat(300_000) }))
                .await?;
        }
        sender.send(&json!({ "done": true })).await
    });
    let (count, mut counted) = tokio::sync::watch::channel(0);
    let receiving = tokio::spawn(async move {
        let mut received = Vec::new();
        while received.len() < GUEST_MESSAGES as usize {
            received.push(relay_number(&relay.receive().await?));
            count.send_replace(received.len());
        }
        let report: Value = relay.receive().await?;

        anyhow::Ok((received, report))
    });
    counted.wait_for(|count| *count >= 5).await?;
    vm.snapshot(
        "saves/checkpoint",
        SnapshotPurpose::Checkpoint,
        &capability_provider().await?,
    )
    .await;

    sending.await??;
    let (received, report) = receiving.await??;
    let expected: Vec<_> = (1..=GUEST_MESSAGES).map(Some).collect();
    assert_eq!(received, expected);
    assert_eq!(
        report,
        json!({ "received": (1..=HOST_MESSAGES).collect::<Vec<_>>(), "whole": true })
    );
    vm.kill().await?;

    Ok(())
}

/// How far the guest's clock is from the host's, either way.
async fn clock_skew(vm: &Qemu) -> anyhow::Result<Duration> {
    let host = SystemTime::now();
    let guest = vm.time().await?;

    Ok(guest
        .duration_since(host)
        .unwrap_or_else(|behind| behind.duration()))
}

/// The guest's `CLOCK_MONOTONIC`.
async fn guest_monotonic(vm: &Qemu) -> anyhow::Result<Duration> {
    let output = vm
        .guest()
        .exec("python3 -c 'import time; print(time.monotonic())'")
        .await?;
    anyhow::ensure!(
        output.success(),
        "reading the guest clock failed: {}",
        output.stderr
    );

    Ok(Duration::from_secs_f64(output.stdout.trim().parse()?))
}

/// A fresh database, opened on `control`, and a file store in `root`.
fn service_storage(
    root: &Path,
    control: &Runtime,
) -> anyhow::Result<(ScratchDatabase, Database, Arc<LocalFileStore>)> {
    let scratch = control.block_on(ScratchDatabase::create(None));
    let store = Arc::new(LocalFileStore::open(root.join("store"))?);
    let database = control.block_on(Database::open(&scratch.url()))?;

    Ok((scratch, database, store))
}

/// Runs the workspace service on `scratch` and `store` in a runtime of its own, with its
/// workspaces in `host` and, with `idle_timeout`, that many seconds before an idle one rests.
/// It opens its own connections to `scratch`, as a separate process would, so shutting the
/// runtime down takes them with it.
fn workspace_service(
    scratch: &ScratchDatabase,
    store: &Arc<LocalFileStore>,
    host: &Path,
    idle_timeout: Option<u64>,
) -> anyhow::Result<Runtime> {
    let mut flags: Vec<OsString> = vec![
        "workspace".into(),
        "--workspace-image-root".into(),
        image_root().into_os_string(),
        "--workspace-default-image".into(),
        image_name().into(),
        "--workspace-root".into(),
        host.as_os_str().to_owned(),
        "--workspace-accelerator".into(),
        accelerator().to_string().into(),
        "--workspace-cpus".into(),
        "4".into(),
        "--workspace-memory-mib".into(),
        "16384".into(),
    ];
    if let Some(seconds) = idle_timeout {
        flags.extend([
            "--workspace-idle-timeout-secs".into(),
            seconds.to_string().into(),
        ]);
    }
    let runtime = Runtime::new()?;
    let database = runtime.block_on(Database::open(&scratch.url()))?;
    runtime.spawn(workspace::run(
        database,
        store.clone(),
        Flags::try_parse_from(flags)?.workspace,
    ));

    Ok(runtime)
}

/// The workspace service's flags, parsed as the `haas` binary parses them.
#[derive(Parser)]
struct Flags {
    #[command(flatten)]
    workspace: WorkspaceArgs,
}

const SMALL: Resources = Resources {
    cpus: NonZeroU16::new(1).unwrap(),
    memory_mib: NonZeroU32::new(512).unwrap(),
};

fn accelerator() -> Accelerator {
    match std::env::var("HAAS_QEMU_ACCELERATOR").as_deref() {
        Ok("kvm") => Accelerator::Kvm,
        _ => Accelerator::Tcg,
    }
}

/// The built-in image the real-VM tests boot: `HAAS_QEMU_IMAGE`, or the default base without
/// it.
fn image_name() -> String {
    std::env::var("HAAS_QEMU_IMAGE").unwrap_or_else(|_| {
        Base::default()
            .to_possible_value()
            .expect("every base has a name")
            .get_name()
            .to_owned()
    })
}

/// Where the real-VM tests keep their images: `HAAS_QEMU_IMAGE_ROOT`, or without it the
/// `directory` `tests/support/images.json` names in this checkout.
fn image_root() -> PathBuf {
    std::env::var_os("HAAS_QEMU_IMAGE_ROOT").map_or_else(
        || {
            let images: Value = serde_json::from_str(include_str!("support/images.json"))
                .expect("images.json is JSON");
            Path::new(env!("CARGO_MANIFEST_DIR")).join(
                images["directory"]
                    .as_str()
                    .expect("images.json names a directory"),
            )
        },
        PathBuf::from,
    )
}

fn base() -> anyhow::Result<Base> {
    Base::from_str(&image_name(), false).map_err(anyhow::Error::msg)
}

/// The image the real-VM tests boot and its metadata, built first if the root lacks it.
async fn image() -> anyhow::Result<(VmImage, ImageMetadata)> {
    built(&Recipe::from(base()?)).await
}

/// A VM booted from `image` in `directory`, with `resources`, ready for commands.
async fn boot(
    image: &VmImage,
    directory: &Path,
    resources: Resources,
    capability_provider: &CapabilityProvider,
) -> anyhow::Result<Qemu> {
    let mut vm = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .accelerator(accelerator())
        .resources(resources)
        .spawn(
            None,
            directory,
            1,
            capability_provider,
            &CapabilityHandles::default(),
        )
        .await?;
    vm.wait_until_ready(capability_provider).await?;

    Ok(vm)
}

/// This host's capability provider, as the workspace service makes it.
async fn capability_provider() -> anyhow::Result<CapabilityProvider> {
    Ok(CapabilityProvider {
        network: NetworkManager::new((Ipv4Addr::LOCALHOST, 0).into()).await?,
    })
}

/// `recipe`'s image and its metadata, built first if the root lacks it.
async fn built(recipe: &Recipe) -> anyhow::Result<(VmImage, ImageMetadata)> {
    let image = VmImageCache::new(image_root())
        .ensure(recipe, &capability_provider().await?, accelerator())
        .await?;
    let metadata = ImageMetadata::read(&image.disk).await?;

    Ok((image, metadata))
}

/// Shell that sets `$data` to the name the guest gives the relay's NIC, which differs by
/// distro.
const DATA_NIC: &str = "data=$(ip -o link | awk -F': ' '/52:54:00:12:34:57/ { print $2 }')";

/// A guest command that succeeds when the DNS server at `server` answers a query within five
/// seconds.
fn dns_query(server: &str) -> String {
    format!(
        "python3 -c 'import socket; s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); \
         s.settimeout(5); \
         s.sendto(bytes.fromhex(\"123401000001000000000000076578616d706c6503636f6d0000010001\"), \
         (\"{server}\", 53)); s.recv(512)'"
    )
}

/// The OS and workspace disk chains a manifest names, base first.
fn chains(directory: &Path, manifest: &Manifest) -> anyhow::Result<(Vec<PathBuf>, Vec<PathBuf>)> {
    let manifest = serde_json::to_value(manifest)?;
    let chain = |disk: &str| -> Vec<PathBuf> {
        manifest["disks"][disk]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| directory.join("disks").join(name.as_str().unwrap()))
            .collect()
    };

    Ok((chain("os"), chain("workspace")))
}

fn vm_directory(root: &Path, name: &str) -> anyhow::Result<PathBuf> {
    let directory = root.join(name);
    std::fs::create_dir(&directory)?;

    Ok(directory)
}

fn host(command: &mut Command) -> anyhow::Result<String> {
    let output = command.output()?;
    anyhow::ensure!(
        output.status.success(),
        "{command:?}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    Ok(String::from_utf8(output.stdout)?)
}

#[tokio::test]
#[ignore = "requires QEMU and e2fsprogs"]
async fn hibernation_disk_is_consistent_offline() -> anyhow::Result<()> {
    let (image, _) = image().await?;
    let root = tempfile::tempdir()?;
    let directory = vm_directory(root.path(), "vm")?;
    let mut vm = boot(
        &image,
        &directory,
        Resources::default(),
        &capability_provider().await?,
    )
    .await?;

    // Deliberately unsynced: the checkpoint itself must flush it.
    let written = vm
        .guest()
        .exec("echo offline-value > /home/haas/offline-value && echo workspace-value > /workspace/value")
        .await?;
    assert!(written.success(), "{}", written.stderr);
    let root_device = vm
        .guest()
        .exec("awk '$2 == \"/\" { print $1 }' /proc/mounts")
        .await?;
    assert!(root_device.success(), "{}", root_device.stderr);
    let manifest = vm
        .snapshot(
            "saves/hibernated",
            SnapshotPurpose::Hibernate,
            &capability_provider().await?,
        )
        .await;
    vm.kill().await?;
    let manifest = manifest.flatten(&directory, 1).await;
    let (os, workspace) = chains(&directory, &manifest)?;
    assert_eq!((os.len(), workspace.len()), (1, 1));
    assert_eq!(
        workspace_file(&workspace, "value", root.path())?,
        b"workspace-value\n"
    );

    // The root filesystem is the whole disk (Alpine) or one of its partitions (Ubuntu).
    let raw = root.path().join("disk.raw");
    host(
        Command::new("qemu-img")
            .args(["convert", "-O", "raw"])
            .arg(&os[0])
            .arg(&raw),
    )?;
    let partition = root_device
        .stdout
        .trim()
        .trim_start_matches(|c: char| !c.is_ascii_digit());
    let root_filesystem = if partition.is_empty() {
        raw.display().to_string()
    } else {
        let table: Value =
            serde_json::from_str(&host(Command::new("sfdisk").arg("--json").arg(&raw))?)?;
        let start = table["partitiontable"]["partitions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| {
                entry["node"]
                    .as_str()
                    .unwrap()
                    .ends_with(&format!("raw{partition}"))
            })
            .unwrap()["start"]
            .as_u64()
            .unwrap();
        format!("{}?offset={}", raw.display(), start * 512)
    };
    host(Command::new("e2fsck").arg("-fn").arg(&root_filesystem))?;
    let contents = host(
        Command::new("debugfs")
            .args(["-R", "cat /home/haas/offline-value"])
            .arg(&root_filesystem),
    )?;
    assert_eq!(contents, "offline-value\n");

    // The workspace disk is its own whole-disk ext4 filesystem, kept sparse.
    let workspace = &workspace[0];
    assert_eq!(workspace.extension().unwrap(), "raw");
    let metadata = std::fs::metadata(workspace)?;
    let allocated = metadata.blocks() * 512;
    eprintln!(
        "checkpoint workspace.raw: {} logical bytes, {allocated} allocated bytes",
        metadata.len()
    );
    assert!(
        allocated * 16 < metadata.len(),
        "workspace disk is not sparse"
    );
    host(Command::new("e2fsck").arg("-fn").arg(workspace))?;
    let contents = host(
        Command::new("debugfs")
            .args(["-R", "cat /value"])
            .arg(workspace),
    )?;
    assert_eq!(contents, "workspace-value\n");

    Ok(())
}

#[test]
#[ignore = "requires QEMU and e2fsprogs"]
fn real_workspace_saves_restores_and_hibernates_through_the_file_store() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let control = Runtime::new()?;
    // It takes about 60 seconds.
    let timeout = Duration::from_secs(175);
    // Built before the service runs, so no request waits out a build.
    control.block_on(image())?;
    let (scratch, database, store) = service_storage(root.path(), &control)?;
    let database = &database;
    let service = |host: &str| workspace_service(&scratch, &store, &root.path().join(host), None);

    let (workspace, thread) =
        control.block_on(workspace_thread(database, None, Consistency::default()))?;
    let shell = WorkspaceRequest {
        tool: WorkspaceTool::Shell(ShellRequest {
            argv: vec![
                "sh".into(),
                "-c".into(),
                "echo saved > /workspace/value; echo started; cat".into(),
            ],
            workdir: "/workspace".into(),
            stdin: None,
            tty: false,
            yield_time_ms: Some(2000),
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        }),
        checkpoint: true,
    };
    let message = control.block_on(database.append_response(thread, None, &json!("hi")))?;
    let haas::database::Append::Appended(message) = message else {
        anyhow::bail!("The thread takes a message");
    };
    let started = control.block_on(harness_request(database, message, &shell))?;

    // The first holder builds the VM, runs the command and, as it asked, commits its answer
    // with a save.
    let first = service("host-one")?;
    let (answered, result, before_crash) =
        control.block_on(answer(database, thread, started, timeout))?;
    assert_eq!(before_crash.step_ms, before_crash.total_ms);
    let output = command(result)?;
    assert_eq!(output.output, "started\n");
    // Sessions are named by the workspace's sequence index, the thread's first request here.
    assert_eq!(output.session_id, Some(1));
    let pointer = control
        .block_on(database.workspace(workspace))?
        .unwrap()
        .checkpoint_pointer
        .unwrap();
    assert_eq!(
        control.block_on(objects(store.as_ref(), workspace))?,
        control.block_on(save_objects(store.as_ref(), workspace, &pointer))?,
        "only the latest save is stored"
    );

    // A crash: the holder and its VM vanish without a word, and another host restores the
    // latest save once the lease expires.
    first.shutdown_background();
    let write = WorkspaceRequest {
        tool: WorkspaceTool::WriteStdin(WriteStdinRequest {
            session_id: 1,
            chars: "hello\n".into(),
            yield_time_ms: 2000,
        }),
        checkpoint: true,
    };
    let written = control.block_on(harness_request(database, answered, &write))?;
    let crashed = Instant::now();
    let second = service("host-two")?;
    let (_, result, after_restore) =
        control.block_on(answer(database, thread, written, timeout))?;
    let output = command(result)?;
    assert_eq!(
        output.output, "hello\n",
        "the restored session continues after the output already returned"
    );
    assert_eq!(
        after_restore.total_ms,
        before_crash.total_ms + after_restore.step_ms
    );
    // The second host waits out the crashed holder's 30-second lease, during which no guest
    // runs, so the still-running session must not gain it.
    assert!(
        after_restore.step_ms + 10_000 < crashed.elapsed().as_millis() as u64,
        "the session counts only while the guest ran, not the outage: {after_restore:?}"
    );
    let restored = pointer.rsplit('/').nth(1).unwrap();
    assert!(
        !root
            .path()
            .join(format!("host-two/{}/saves/{restored}", workspace.0))
            .exists(),
        "the replaced save's memory image is removed from the host"
    );

    // Death takes a final hibernation, keeps only it and releases the workspace.
    control.block_on(database.mark_workspace_dead(workspace))?;
    let host = root.path().join(format!("host-two/{}", workspace.0));
    control.block_on(async {
        tokio::time::timeout(timeout, async {
            while host.exists() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
    })?;
    second.shutdown_background();
    let pointer = control
        .block_on(database.workspace(workspace))?
        .unwrap()
        .checkpoint_pointer
        .unwrap();
    assert_eq!(
        control.block_on(objects(store.as_ref(), workspace))?,
        control.block_on(save_objects(store.as_ref(), workspace, &pointer))?,
    );
    let save: Value = serde_json::from_slice(
        &control.block_on(store.get_bytes(&ObjectKey::new(pointer.as_str())?))?,
    )?;
    let manifest: Manifest = serde_json::from_value(save["vm"].clone())?;
    let local = root.path().join("offline");
    for file in manifest.files().filter(|file| file.starts_with("disks/")) {
        std::fs::create_dir_all(local.join("disks"))?;
        control.block_on(store.get_file(
            &ObjectKey::new(format!("workspaces/{}/{file}", workspace.0))?,
            &local.join(&file),
        ))?;
    }
    let (_, chain) = chains(&local, &manifest)?;
    assert_eq!(workspace_file(&chain, "value", root.path())?, b"saved\n");

    Ok(())
}

#[test]
#[ignore = "requires QEMU"]
fn real_workspace_copies_files_in_and_out_and_snapshots() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let control = Runtime::new()?;
    // It takes about 20 seconds.
    let timeout = Duration::from_secs(55);
    // Built before the service runs, so no request waits out a build.
    control.block_on(image())?;
    let (scratch, database, store) = service_storage(root.path(), &control)?;
    let database = &database;
    let service = workspace_service(&scratch, &store, &root.path().join("host"), None)?;

    let (_, thread) = control.block_on(workspace_thread(database, None, Consistency::default()))?;
    let message = control.block_on(database.append_response(thread, None, &json!("hi")))?;
    let haas::database::Append::Appended(mut after) = message else {
        anyhow::bail!("The thread takes a message");
    };
    let mut ask = |tool: WorkspaceTool| -> anyhow::Result<WorkspaceResult> {
        let request = WorkspaceRequest {
            tool,
            checkpoint: false,
        };
        let asked = control.block_on(harness_request(database, after, &request))?;
        let (answered, result, _) = control.block_on(answer(database, thread, asked, timeout))?;
        after = answered;
        Ok(result)
    };
    let stored = |key: &str| -> anyhow::Result<Vec<u8>> {
        Ok(control
            .block_on(store.get_bytes(&ObjectKey::new(key)?))?
            .to_vec())
    };

    let binary: Vec<u8> = (0..=255).cycle().take(70_000).collect();
    control.block_on(store.put_bytes(&ObjectKey::new("files/input")?, binary.clone().into()))?;
    let written = ask(WorkspaceTool::WriteFile {
        path: "data/blob.bin".into(),
        key: "files/input".into(),
    })?;
    assert_eq!(written, WorkspaceResult::Written);
    let WorkspaceResult::File { key, size } = ask(WorkspaceTool::ReadFile {
        path: "data/blob.bin".into(),
    })?
    else {
        anyhow::bail!("Expected a file");
    };
    assert_eq!(size, binary.len() as u64);
    assert_eq!(stored(&key)?, binary, "the bytes come back unchanged");
    assert_eq!(
        ask(WorkspaceTool::ReadFile {
            path: "missing.txt".into(),
        })?,
        WorkspaceResult::FileError(FileError::Missing)
    );
    assert_eq!(
        ask(WorkspaceTool::WriteFile {
            path: "data/blob.bin/inner".into(),
            key: "files/input".into(),
        })?,
        WorkspaceResult::FileError(FileError::NotDirectory)
    );

    let shell = ShellRequest {
        argv: vec![
            "sh".into(),
            "-c".into(),
            "mkdir -p src/a && echo 1 > src/a/b.py && echo 2 > src/run.log && echo 3 > top.md \
             && mkfifo pipe"
                .into(),
        ],
        workdir: "/workspace".into(),
        stdin: None,
        tty: false,
        yield_time_ms: None,
        timeout_ms: None,
        after_exit: AfterExit::KillGroup,
    };
    command(ask(WorkspaceTool::Shell(shell))?)?;
    // A FIFO is refused instead of blocking the workspace until the transfer limit.
    assert_eq!(
        ask(WorkspaceTool::ReadFile {
            path: "pipe".into(),
        })?,
        WorkspaceResult::FileError(FileError::NotRegularFile)
    );
    let WorkspaceResult::File { key, .. } = ask(WorkspaceTool::Snapshot {
        include: vec!["src".into()],
        exclude: vec!["*.log".into()],
    })?
    else {
        anyhow::bail!("Expected a snapshot");
    };
    let tarball = root.path().join("snapshot.tar.gz");
    std::fs::write(&tarball, stored(&key)?)?;
    let listed = host(Command::new("tar").arg("tzf").arg(&tarball))?;
    assert_eq!(listed.lines().collect::<Vec<_>>(), ["src/a/b.py"]);

    service.shutdown_background();
    Ok(())
}

#[test]
#[ignore = "requires QEMU"]
fn the_guests_codex_exec_server_writes_and_reads_files_and_runs_a_process() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let control = Runtime::new()?;
    let timeout = Duration::from_secs(55);
    control.block_on(image())?;
    let (scratch, database, store) = service_storage(root.path(), &control)?;
    let database = &database;
    let service = workspace_service(&scratch, &store, &root.path().join("host"), None)?;
    let (_, thread) = control.block_on(workspace_thread(database, None, Consistency::default()))?;
    let haas::database::Append::Appended(mut after) =
        control.block_on(database.append_response(thread, None, &json!("hi")))?
    else {
        anyhow::bail!("The thread takes a message");
    };
    // Each request Codex sent its own exec-server, and that server's answer.
    let exchanges: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/codex_exec_server.json"))?;
    let mut ask = |body: Value| -> anyhow::Result<Value> {
        let request = WorkspaceRequest {
            tool: WorkspaceTool::Operation(OperationRequest {
                handler: "codex-exec-server".into(),
                body,
            }),
            checkpoint: false,
        };
        let asked = control.block_on(harness_request(database, after, &request))?;
        let (answered, result, _) = control.block_on(answer(database, thread, asked, timeout))?;
        after = answered;
        let WorkspaceResult::Operation(answer) = result else {
            anyhow::bail!("Expected the exec-server's answer, got {result:?}");
        };
        Ok(answer)
    };

    // Creating `notes`, writing `notes/hello.txt` and reading it back.
    for exchange in &exchanges[6..8] {
        assert_eq!(ask(exchange["request"].clone())?, exchange["answer"]);
    }
    let read = ask(exchanges[4]["request"].clone())?;
    assert_eq!(read, json!({ "result": { "dataBase64": "aGVsbG8K" } }));

    // Running `echo hi`, then reading it until it closes.
    let start = &exchanges[9];
    assert_eq!(ask(start["request"].clone())?, start["answer"]);
    let process = &start["request"]["params"]["processId"];
    let (mut output, mut seq) = (Vec::new(), 0);
    let ended = loop {
        let read = ask(json!({
            "method": "process/read",
            "params": { "processId": process, "afterSeq": seq, "maxBytes": null, "waitMs": 30_000 },
        }))?;
        let result = &read["result"];
        for chunk in result["chunks"].as_array().unwrap() {
            output.extend(STANDARD.decode(chunk["chunk"].as_str().unwrap())?);
        }
        seq = result["nextSeq"].as_u64().unwrap() - 1;
        if result["closed"] == true {
            break read;
        }
    };
    assert_eq!(output, b"hi\n");
    assert_eq!(ended["result"]["exited"], true);
    assert_eq!(ended["result"]["exitCode"], 0);

    service.shutdown_background();
    Ok(())
}

#[test]
#[ignore = "requires QEMU"]
fn real_workspace_hibernates_when_idle_and_wakes_on_its_next_request() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let control = Runtime::new()?;
    // It takes about 35 seconds.
    let timeout = Duration::from_secs(95);
    // Built before the service runs, so no request waits out a build.
    control.block_on(image())?;
    let (scratch, database, store) = service_storage(root.path(), &control)?;
    let database = &database;
    let service = workspace_service(&scratch, &store, &root.path().join("host"), Some(2))?;
    let (workspace, thread) =
        control.block_on(workspace_thread(database, None, Consistency::default()))?;
    let shell = |script: &str, yield_time_ms| WorkspaceRequest {
        tool: WorkspaceTool::Shell(ShellRequest {
            argv: vec!["sh".into(), "-c".into(), script.into()],
            workdir: "/".into(),
            stdin: None,
            tty: false,
            yield_time_ms,
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        }),
        checkpoint: false,
    };
    // The purpose of the save the workspace points at.
    let purpose = || -> anyhow::Result<Value> {
        let pointer = control
            .block_on(database.workspace(workspace))?
            .unwrap()
            .checkpoint_pointer
            .unwrap();
        let save: Value = serde_json::from_slice(
            &control.block_on(store.get_bytes(&ObjectKey::new(pointer.as_str())?))?,
        )?;

        Ok(save["vm"]["purpose"].clone())
    };
    let message = control.block_on(database.append_response(thread, None, &json!("hi")))?;
    let haas::database::Append::Appended(message) = message else {
        anyhow::bail!("The thread takes a message");
    };

    // A command still running past the idle timeout keeps the workspace awake.
    let running = control.block_on(harness_request(
        database,
        message,
        &shell("echo kept > /home/haas/value; sleep 6", Some(500)),
    ))?;
    let (answered, result, _) = control.block_on(answer(database, thread, running, timeout))?;
    assert_eq!(command(result)?.session_id, Some(1));
    std::thread::sleep(Duration::from_secs(4));
    assert_eq!(
        purpose()?,
        json!("checkpoint"),
        "a running command keeps it awake"
    );

    // Once the command exits and the timeout passes, it hibernates, keeping only that save's
    // disks on the host.
    let waited = Instant::now();
    while purpose()? != json!("hibernate") {
        anyhow::ensure!(
            waited.elapsed() < timeout,
            "the idle workspace never hibernated"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let pointer = control
        .block_on(database.workspace(workspace))?
        .unwrap()
        .checkpoint_pointer
        .unwrap();
    assert_eq!(
        control.block_on(objects(store.as_ref(), workspace))?,
        control.block_on(save_objects(store.as_ref(), workspace, &pointer))?,
        "only the hibernation is stored"
    );
    let host = root.path().join(format!("host/{}", workspace.0));
    let save: Value = serde_json::from_slice(
        &control.block_on(store.get_bytes(&ObjectKey::new(pointer.as_str())?))?,
    )?;
    let manifest: Manifest = serde_json::from_value(save["vm"].clone())?;
    let kept: BTreeSet<String> = manifest
        .files()
        .filter_map(|file| file.strip_prefix("disks/").map(str::to_owned))
        .collect();
    control.block_on(async {
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let mut disks = BTreeSet::new();
                for entry in std::fs::read_dir(host.join("disks"))? {
                    disks.insert(entry?.file_name().to_string_lossy().into_owned());
                }
                if disks == kept {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
    })??;

    // Its next request claims it again and restores it.
    let read = control.block_on(harness_request(
        database,
        answered,
        &shell("cat /home/haas/value", None),
    ))?;
    let (_, result, _) = control.block_on(answer(database, thread, read, timeout))?;
    assert_eq!(command(result)?.output, "kept\n");

    // Deleted while it sleeps, it is claimed once more to clean up its host directory.
    let rested = control
        .block_on(database.workspace(workspace))?
        .unwrap()
        .checkpoint_pointer;
    let waited = Instant::now();
    while control
        .block_on(database.workspace(workspace))?
        .unwrap()
        .checkpoint_pointer
        == rested
    {
        anyhow::ensure!(
            waited.elapsed() < timeout,
            "the woken workspace never hibernated again"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    control.block_on(database.mark_workspace_dead(workspace))?;
    let waited = Instant::now();
    while control
        .block_on(database.workspace(workspace))?
        .unwrap()
        .state
        != WorkspaceState::Deleted
    {
        anyhow::ensure!(
            waited.elapsed() < timeout,
            "the sleeping workspace was never cleaned up"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(!host.exists(), "its host directory is removed");

    service.shutdown_background();
    Ok(())
}

/// Reads the file `name` at the root of the workspace disk whose chain is `chain`, with host
/// tools, converting the chain to a raw file in `scratch` first.
fn workspace_file(chain: &[PathBuf], name: &str, scratch: &Path) -> anyhow::Result<Vec<u8>> {
    let raw = scratch.join("workspace-file.raw");
    host(
        Command::new("qemu-img")
            .args(["convert", "-O", "raw"])
            .arg(chain.last().expect("disk chains are never empty"))
            .arg(&raw),
    )?;
    let output = Command::new("debugfs")
        .args(["-R", &format!("cat /{name}")])
        .arg(&raw)
        .output()?;
    std::fs::remove_file(&raw)?;
    anyhow::ensure!(
        output.status.success(),
        "debugfs: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    Ok(output.stdout)
}

/// Commits a workspace request as the harness would, after the log entry `after`.
async fn harness_request(
    database: &Database,
    after: EventId,
    request: &WorkspaceRequest,
) -> anyhow::Result<EventId> {
    let lease = database
        .claim_tree("harness", Duration::from_secs(30))
        .await?
        .ok_or_else(|| anyhow::anyhow!("The thread has work"))?;
    let data = serde_json::to_value(Request::Workspace(request.clone()))?;
    let entry = shared::request(Target::Workspace, data);
    let Commit::Committed { ids, .. } = lease
        .commit(lease.root().id, after, vec![entry], true)
        .await?
    else {
        anyhow::bail!("The harness commit failed");
    };

    Ok(ids[0])
}

/// Waits for the workspace's answer to `request`, looking again each time `thread`'s log
/// changes.
async fn answer(
    database: &Database,
    thread: ThreadId,
    request: EventId,
    timeout: Duration,
) -> anyhow::Result<(EventId, WorkspaceResult, CommandTime)> {
    let mut changes = database.subscribe();
    tokio::time::timeout(timeout, async {
        loop {
            let log = database.read_log(thread, request, 100).await?;
            if let Some(row) = log.iter().find(|row| row.responds_to == Some(request)) {
                let Response::Workspace {
                    result,
                    command_time,
                } = serde_json::from_value(row.data.clone())?
                else {
                    anyhow::bail!("Not a workspace answer: {}", row.data);
                };
                return Ok((row.event_id, result, command_time));
            }

            changes
                .changed(
                    |signal| matches!(signal, Signal::Thread { thread: changed, .. } if changed == thread),
                    None,
                )
                .await?;
        }
    })
    .await?
}

fn command(result: WorkspaceResult) -> anyhow::Result<CommandResult> {
    match result {
        WorkspaceResult::Command(output) => Ok(output),
        other => anyhow::bail!("Expected command output, got {other:?}"),
    }
}

/// Every object stored under the workspace's prefix.
async fn objects(
    store: &dyn FileStore,
    workspace: WorkspaceId,
) -> anyhow::Result<BTreeSet<String>> {
    let prefix = ObjectKey::new(format!("workspaces/{}", workspace.0))?;

    Ok(store
        .list(&prefix)
        .await?
        .into_iter()
        .map(|key| key.as_str().to_string())
        .collect())
}

/// The objects of the save `pointer` names: its manifest and listed files.
async fn save_objects(
    store: &dyn FileStore,
    workspace: WorkspaceId,
    pointer: &str,
) -> anyhow::Result<BTreeSet<String>> {
    let save: Value = serde_json::from_slice(&store.get_bytes(&ObjectKey::new(pointer)?).await?)?;
    let manifest: Manifest = serde_json::from_value(save["vm"].clone())?;
    let mut objects: BTreeSet<String> = manifest
        .files()
        .map(|file| format!("workspaces/{}/{file}", workspace.0))
        .collect();
    objects.insert(pointer.to_string());

    Ok(objects)
}
