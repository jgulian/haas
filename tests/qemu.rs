use bytes::Bytes;
use clap::{Parser, ValueEnum};
use haas::{
    capabilities::{CapabilityHandles, CapabilityProvider, NetworkManager},
    database::{
        Commit, Consistency, Database, EventId, Keyed, ModelCaller, NewEntry, NewThread, Target,
        ThreadId, ThreadMetadata, WorkspaceId, WorkspaceState,
    },
    file_store::{FileStore, LocalFileStore, ObjectKey},
    harness::{
        HarnessType,
        contract::{Request, Response},
    },
    tools::{
        AfterExit, CommandResult, CommandTime, FileError, ShellRequest, WorkspaceRequest,
        WorkspaceResult, WorkspaceTool, WriteStdinRequest,
    },
    vm::{
        DeviceConfig, Resources,
        qemu::{
            Accelerator, Base, Image, ImageMetadata, Images, InodeKind, Manifest, OfflineDisk,
            Qemu, Recipe,
        },
    },
    workspace::{self, WorkspaceArgs},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    num::{NonZeroU16, NonZeroU32},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, UdpSocket, UnixStream},
    runtime::Runtime,
};

#[tokio::test]
async fn startup_requires_an_existing_directory_without_a_runtime() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let runtime = root.path().join("runtime");
    std::fs::create_dir(&runtime)?;
    std::fs::write(runtime.join("keep"), b"retained")?;
    let builder = Qemu::builder(root.path().join("base.qcow2"));

    // Directory validation happens before invoking qemu-img or starting QEMU.
    assert!(
        builder
            .clone()
            .spawn(
                None,
                root.path(),
                1,
                &capability_provider()?,
                &CapabilityHandles::default()
            )
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(runtime.join("keep"))?, b"retained");
    assert!(
        builder
            .spawn(
                None,
                &root.path().join("missing"),
                1,
                &capability_provider()?,
                &CapabilityHandles::default(),
            )
            .await
            .is_err()
    );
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
    let capability_provider = capability_provider()?;
    let mut vm = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .identity(&image.identity_file)
        .accelerator(accelerator())
        .resources(SMALL)
        .spawn(
            None,
            &directory,
            1,
            &capability_provider,
            &CapabilityHandles::default(),
        )
        .await?;
    vm.wait_until_ready(&capability_provider).await?;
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
    vm.persist("saves/persisted", &capability_provider).await?;
    reach_gateway(&vm, &metadata.root).await?;

    let (manifest, stopped) = vm
        .hibernate("saves/hibernated", &capability_provider)
        .await?;
    stopped.kill().await?;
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

/// Serves `body` at `/payload` to one HTTP client on a listener at a host address the relay
/// reaches, in the IP version of `route`; returns the address and the server's task.
async fn serve_payload(
    route: &str,
    body: String,
) -> anyhow::Result<(SocketAddr, tokio::task::JoinHandle<anyhow::Result<()>>)> {
    // The host's source address toward `route` is one the relay can dial.
    let unspecified = if route.starts_with('[') {
        "[::]:0"
    } else {
        "0.0.0.0:0"
    };
    let probe = UdpSocket::bind(unspecified).await?;
    probe.connect(route).await?;
    let listener = TcpListener::bind((probe.local_addr()?.ip(), 0)).await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await?;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let byte = stream.read_u8().await?;
            request.push(byte);
            anyhow::ensure!(request.len() < 8192, "request header too large");
        }
        anyhow::ensure!(request.starts_with(b"GET /payload "), "unexpected request");
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(body.as_bytes()).await?;
        stream.shutdown().await?;
        Ok::<_, anyhow::Error>(())
    });

    Ok((address, server))
}

#[tokio::test]
#[ignore = "requires QEMU and host IPv6"]
async fn socket_network_tcp_download() -> anyhow::Result<()> {
    let body = "relay-data-0123456789\n".repeat(16384);
    let (address, server) = serve_payload("192.0.2.1:80", body.clone()).await?;
    let (address_v6, server_v6) = serve_payload("[2001:db8::1]:80", body.clone()).await?;
    let root = tempfile::tempdir()?;
    let (image, _) = image().await?;
    let mut vm = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .identity(&image.identity_file)
        .accelerator(accelerator())
        .resources(SMALL)
        .spawn(
            None,
            &vm_directory(root.path(), "vm")?,
            1,
            &capability_provider()?,
            &CapabilityHandles::default(),
        )
        .await?;
    // Wait for cloud-init: SSH readiness alone does not imply boot setup is finished.
    // The test takes about 20 seconds.
    tokio::time::timeout(Duration::from_secs(55), async {
        loop {
            if let Ok(output) = vm
                .guest()
                .exec("test -f /var/lib/cloud/instance/boot-finished")
                .await
                && output.success()
            {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await?;
    vm.wait_until_ready(&capability_provider()?).await?;
    let routes = vm
        .guest()
        .exec(
            "ip -4 route get 198.51.100.10; ip -4 route get 10.0.2.2; ip -6 route get 2001:db8::10",
        )
        .await?;
    anyhow::ensure!(routes.success(), "{}", routes.stderr);
    let lines: Vec<_> = routes
        .stdout
        .lines()
        .filter(|line| !line.trim_start().starts_with("cache"))
        .collect();
    assert!(lines[0].contains("src 192.0.2.2"), "{}", routes.stdout);
    assert!(lines[1].contains("src 10.0.2.15"), "{}", routes.stdout);
    assert!(lines[2].contains("src fd00::2"), "{}", routes.stdout);

    // QEMU's network reaches neither the host's loopback services nor its DNS.
    let loopback = TcpListener::bind("127.0.0.1:0").await?;
    let loopback_port = loopback.local_addr()?.port();
    let escape = vm
        .guest()
        .exec(&format!(
            "python3 -c 'import socket; socket.create_connection((\"10.0.2.2\", {loopback_port}), 5)'"
        ))
        .await?;
    assert!(!escape.success(), "{} {}", escape.stdout, escape.stderr);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), loopback.accept())
            .await
            .is_err(),
        "The guest reached the host's loopback through QEMU's network"
    );
    let qemu_dns = vm.guest().exec(&dns_query("10.0.2.3")).await?;
    assert!(!qemu_dns.success(), "{}", qemu_dns.stdout);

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
    for address in [address, address_v6] {
        let result = tokio::time::timeout(
            Duration::from_secs(45),
            vm.guest()
                .exec(&format!("python3 -c {FETCH} http://{address}/payload")),
        )
        .await??;
        anyhow::ensure!(result.success(), "{address}: {}", result.stderr);
        assert_eq!(result.stdout, body, "{address}");
    }
    server.await??;
    server_v6.await??;
    vm.kill().await?;
    Ok(())
}

/// A user-defined image is an overlay on its base's image, and a VM booted from it has its
/// packages and what its script left.
#[tokio::test]
#[ignore = "requires QEMU"]
async fn a_user_defined_image_adds_its_packages_and_script() -> anyhow::Result<()> {
    let recipe = Recipe {
        base: base()?,
        packages: vec!["jq".into()],
        script: Some("echo layered > /etc/haas-layer".into()),
    };
    let (image, metadata) = built(&recipe).await?;
    assert_eq!(metadata.recipe, recipe);
    let info: Value = serde_json::from_str(&host(
        Command::new("qemu-img")
            .args(["info", "--output=json"])
            .arg(&image.disk),
    )?)?;
    assert_eq!(
        info["backing-filename"],
        format!("../{}/base.qcow2", Recipe::from(base()?).id())
    );

    let root = tempfile::tempdir()?;
    let mut vm = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .identity(&image.identity_file)
        .accelerator(accelerator())
        .spawn(
            None,
            &vm_directory(root.path(), "vm")?,
            1,
            &capability_provider()?,
            &CapabilityHandles::default(),
        )
        .await?;
    vm.wait_until_ready(&capability_provider()?).await?;
    let output = vm
        .guest()
        .exec("echo '{\"a\": 1}' | jq .a && cat /etc/haas-layer")
        .await?;
    assert!(output.success(), "{}", output.stderr);
    assert_eq!(output.stdout, "1\nlayered\n");
    vm.kill().await?;

    Ok(())
}

/// A VM directory long enough that `<runtime>/qmp.sock` alone exceeds the 108-byte
/// `sockaddr_un.sun_path` limit, which used to make QMP startup time out misleadingly.
#[tokio::test]
#[ignore = "requires QEMU"]
async fn boots_with_a_runtime_directory_path_longer_than_a_unix_socket_path() -> anyhow::Result<()>
{
    let root = tempfile::tempdir()?;
    let (image, _) = image().await?;
    let long_name = "runtime-directory-padding-".to_string() + &"x".repeat(100);
    let directory = vm_directory(root.path(), &long_name)?;
    assert!(directory.join("runtime/qmp.sock").as_os_str().len() > 108);

    let mut vm = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .identity(&image.identity_file)
        .accelerator(accelerator())
        .resources(SMALL)
        .spawn(
            None,
            &directory,
            1,
            &capability_provider()?,
            &CapabilityHandles::default(),
        )
        .await?;
    vm.wait_until_ready(&capability_provider()?).await?;
    assert!(vm.guest().exec("true").await?.success());
    vm.persist("saves/persisted", &capability_provider()?)
        .await?;
    vm.kill().await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU"]
async fn the_guest_clock_matches_the_host() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let (image, _) = image().await?;
    let mut vm = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .identity(&image.identity_file)
        .accelerator(accelerator())
        .resources(SMALL)
        .spawn(
            None,
            &vm_directory(root.path(), "vm")?,
            1,
            &capability_provider()?,
            &CapabilityHandles::default(),
        )
        .await?;
    vm.wait_until_ready(&capability_provider()?).await?;

    // The guest boots from the host's clock, at the RTC's one-second resolution.
    let host = SystemTime::now();
    let guest = vm.time().await?;
    let skew = guest
        .duration_since(host)
        .unwrap_or_else(|behind| behind.duration());
    anyhow::ensure!(skew < Duration::from_secs(2), "guest clock is {skew:?} off");
    vm.kill().await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU"]
async fn the_guest_clock_is_current_after_a_save_and_a_restore() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let (image, _) = image().await?;
    let directory = vm_directory(root.path(), "vm")?;
    let mut vm = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .identity(&image.identity_file)
        .accelerator(accelerator())
        .resources(SMALL)
        .spawn(
            None,
            &directory,
            1,
            &capability_provider()?,
            &CapabilityHandles::default(),
        )
        .await?;
    vm.wait_until_ready(&capability_provider()?).await?;

    // The VM's cgroup has measured the boot.
    let booted = vm.usage()?;
    anyhow::ensure!(
        booted.cpu_ms > 0 && booted.memory_peak_bytes > 0,
        "a booted VM used nothing: {booted:?}"
    );

    // A save pauses the guest while it captures memory.
    vm.persist("saves/persisted", &capability_provider()?)
        .await?;
    let skew = clock_skew(&vm).await?;
    anyhow::ensure!(
        skew < Duration::from_secs(2),
        "after a save the guest clock is {skew:?} off"
    );

    // A restore resumes the guest long after the save captured its clock.
    let before = guest_monotonic(&vm).await?;
    let (manifest, stopped) = vm
        .hibernate("saves/hibernated", &capability_provider()?)
        .await?;
    stopped.kill().await?;
    tokio::time::sleep(Duration::from_secs(10)).await;
    let restored = Qemu::restore(
        manifest,
        &directory,
        2,
        &capability_provider()?,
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
        elapsed < Duration::from_secs(5),
        "the guest's monotonic clock advanced {elapsed:?} across a 10 s save"
    );
    restored.kill().await?;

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

async fn qmp(vm: &Qemu, command: &str, arguments: Value) -> anyhow::Result<Value> {
    let (reader, mut writer) = UnixStream::connect(vm.qmp_socket_path())
        .await?
        .into_split();
    let mut lines = BufReader::new(reader).lines();
    let request = json!({ "execute": command, "arguments": arguments, "id": 1 });
    writer
        .write_all(format!("{{\"execute\":\"qmp_capabilities\"}}\n{request}\n").as_bytes())
        .await?;

    // The greeting and capabilities reply precede the command's reply.
    loop {
        let line = lines.next_line().await?.unwrap_or_default();
        let reply: Value = serde_json::from_str(&line)?;
        anyhow::ensure!(reply.get("error").is_none(), "QMP {command}: {reply}");
        if reply["id"] == 1 {
            return Ok(reply["return"].clone());
        }
    }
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
async fn image() -> anyhow::Result<(Image, ImageMetadata)> {
    built(&Recipe::from(base()?)).await
}

/// This host's capability capability_provider, as the workspace service makes them.
fn capability_provider() -> anyhow::Result<CapabilityProvider> {
    Ok(CapabilityProvider {
        network: NetworkManager::new()?,
    })
}

/// `recipe`'s image and its metadata, built first if the root lacks it.
async fn built(recipe: &Recipe) -> anyhow::Result<(Image, ImageMetadata)> {
    let image = Images::new(image_root())
        .ensure(recipe, &capability_provider()?, accelerator())
        .await?;
    let metadata = ImageMetadata::read(&image.disk).await?;

    Ok((image, metadata))
}

/// Shell that sets `$data` to the name the guest gives the relay's NIC, which differs by
/// distro.
const DATA_NIC: &str = "data=$(ip -o link | awk -F': ' '/52:54:00:12:34:57/ { print $2 }')";

/// A guest command that prints the body at the URL its first argument names.
const FETCH: &str = "'import sys, urllib.request; \
                     sys.stdout.write(urllib.request.urlopen(sys.argv[1], timeout=30).read().decode())'";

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

/// Requires qemu-img, sfdisk, mkfs.ext4, e2fsck and debugfs on the host.
#[tokio::test]
#[ignore = "requires QEMU and e2fsprogs"]
async fn hibernation_disk_is_consistent_offline_and_failures_thaw() -> anyhow::Result<()> {
    let (image, _) = image().await?;
    let root = tempfile::tempdir()?;
    let directory = vm_directory(root.path(), "vm")?;
    let mut vm = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .identity(&image.identity_file)
        .accelerator(accelerator())
        .spawn(
            None,
            &directory,
            1,
            &capability_provider()?,
            &CapabilityHandles::default(),
        )
        .await?;
    vm.wait_until_ready(&capability_provider()?).await?;

    // Multifd needs a multi-channel transport, so the exec: migration fails after the freeze.
    let multifd = |state| json!({ "capabilities": [{ "capability": "multifd", "state": state }] });
    qmp(&vm, "migrate-set-capabilities", multifd(true)).await?;
    let Err(failed) = vm.hibernate("saves/failed", &capability_provider()?).await else {
        anyhow::bail!("A hibernation without a working migration fails");
    };
    let vm = *failed.vm;
    qmp(&vm, "migrate-set-capabilities", multifd(false)).await?;
    let thawed = vm
        .guest()
        .exec_with_input(
            "echo thawed > /home/haas/thawed && sync",
            &[],
            // The test takes about 15 seconds.
            Some(Duration::from_secs(45)),
        )
        .await?;
    assert!(thawed.success(), "{}", thawed.stderr);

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
    let (manifest, stopped) = vm
        .hibernate("saves/hibernated", &capability_provider()?)
        .await?;
    stopped.kill().await?;
    let (os, workspace) = chains(&directory, &manifest)?;
    assert_eq!((os.len(), workspace.len()), (1, 1));
    assert_eq!(
        offline_read(&manifest.offline_disk(&directory), "value").await?,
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

/// Runs the workspace service on a real VM: a build and its first tool call's save, a crash
/// and a restore on another host from the file store alone, with the command session the
/// crashed holder started still running, then death's final hibernation.
#[test]
#[ignore = "requires QEMU, e2fsprogs and several minutes"]
fn real_workspace_saves_restores_and_hibernates_through_the_file_store() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let control = Runtime::new()?;
    // It takes about 60 seconds.
    let timeout = Duration::from_secs(175);
    // Built before the service runs, so no request waits out a build.
    control.block_on(image())?;
    let url = format!(
        "sqlite:{}?mode=rwc",
        root.path().join("haas.sqlite").display()
    );
    let store = Arc::new(LocalFileStore::open(root.path().join("store"))?);
    let database = &control.block_on(Database::open(&url))?;
    let service = |host: &str| -> anyhow::Result<Runtime> {
        let runtime = Runtime::new()?;
        runtime.spawn(workspace::run(
            database.clone(),
            store.clone(),
            capability_provider()?,
            Flags::try_parse_from([
                "workspace".into(),
                "--workspace-image-root".into(),
                image_root().into_os_string(),
                "--workspace-default-image".into(),
                image_name().into(),
                "--workspace-root".into(),
                root.path().join(host).into_os_string(),
                "--workspace-accelerator".into(),
                accelerator().to_string().into(),
                "--workspace-cpus".into(),
                "4".into(),
                "--workspace-memory-mib".into(),
                "16384".into(),
            ])?
            .workspace,
        ));

        Ok(runtime)
    };

    let (workspace, thread) = control.block_on(workspace_thread(database))?;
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
    assert_eq!(
        control.block_on(offline_read(&manifest.offline_disk(&local), "value"))?,
        b"saved\n"
    );

    Ok(())
}

/// A real workspace copies a binary file in and out byte for byte, answers a missing file with
/// an error, and snapshots only what the include and exclude globs select.
#[test]
#[ignore = "requires QEMU"]
fn real_workspace_copies_files_in_and_out_and_snapshots() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let control = Runtime::new()?;
    // It takes about 20 seconds.
    let timeout = Duration::from_secs(55);
    // Built before the service runs, so no request waits out a build.
    control.block_on(image())?;
    let url = format!(
        "sqlite:{}?mode=rwc",
        root.path().join("haas.sqlite").display()
    );
    let store = Arc::new(LocalFileStore::open(root.path().join("store"))?);
    let database = &control.block_on(Database::open(&url))?;
    let service = Runtime::new()?;
    service.spawn(workspace::run(
        database.clone(),
        store.clone(),
        capability_provider()?,
        Flags::try_parse_from([
            "workspace".into(),
            "--workspace-image-root".into(),
            image_root().into_os_string(),
            "--workspace-default-image".into(),
            image_name().into(),
            "--workspace-root".into(),
            root.path().join("host").into_os_string(),
            "--workspace-accelerator".into(),
            accelerator().to_string().into(),
            "--workspace-cpus".into(),
            "4".into(),
            "--workspace-memory-mib".into(),
            "16384".into(),
        ])?
        .workspace,
    ));

    let (_, thread) = control.block_on(workspace_thread(database))?;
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
fn real_workspace_hibernates_when_idle_and_wakes_on_its_next_request() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let control = Runtime::new()?;
    // It takes about 35 seconds.
    let timeout = Duration::from_secs(95);
    // Built before the service runs, so no request waits out a build.
    control.block_on(image())?;
    let url = format!(
        "sqlite:{}?mode=rwc",
        root.path().join("haas.sqlite").display()
    );
    let store = Arc::new(LocalFileStore::open(root.path().join("store"))?);
    let database = &control.block_on(Database::open(&url))?;
    let service = Runtime::new()?;
    service.spawn(workspace::run(
        database.clone(),
        store.clone(),
        capability_provider()?,
        Flags::try_parse_from([
            "workspace".into(),
            "--workspace-image-root".into(),
            image_root().into_os_string(),
            "--workspace-default-image".into(),
            image_name().into(),
            "--workspace-root".into(),
            root.path().join("host").into_os_string(),
            "--workspace-accelerator".into(),
            accelerator().to_string().into(),
            "--workspace-cpus".into(),
            "4".into(),
            "--workspace-memory-mib".into(),
            "16384".into(),
            "--workspace-idle-timeout-secs".into(),
            "2".into(),
        ])?
        .workspace,
    ));
    let (workspace, thread) = control.block_on(workspace_thread(database))?;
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
    // The kind of save the workspace points at.
    let kind = || -> anyhow::Result<Value> {
        let pointer = control
            .block_on(database.workspace(workspace))?
            .unwrap()
            .checkpoint_pointer
            .unwrap();
        let save: Value = serde_json::from_slice(
            &control.block_on(store.get_bytes(&ObjectKey::new(pointer.as_str())?))?,
        )?;

        Ok(save["vm"]["kind"].clone())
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
        kind()?,
        json!("persist"),
        "a running command keeps it awake"
    );

    // Once the command exits and the timeout passes, it hibernates, keeping only that save's
    // disks on the host.
    let waited = Instant::now();
    while kind()? != json!("hibernate") {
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

#[test]
#[ignore = "requires QEMU and e2fsprogs"]
fn real_workspace_answers_files_offline_and_replays_writes_on_wake() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let control = Runtime::new()?;
    // It takes about 25 seconds.
    let timeout = Duration::from_secs(70);
    // Built before the service runs, so no request waits out a build.
    control.block_on(image())?;
    let url = format!(
        "sqlite:{}?mode=rwc",
        root.path().join("haas.sqlite").display()
    );
    let store = Arc::new(LocalFileStore::open(root.path().join("store"))?);
    let database = &control.block_on(Database::open(&url))?;
    let service = Runtime::new()?;
    service.spawn(workspace::run(
        database.clone(),
        store.clone(),
        capability_provider()?,
        Flags::try_parse_from([
            "workspace".into(),
            "--workspace-image-root".into(),
            image_root().into_os_string(),
            "--workspace-default-image".into(),
            image_name().into(),
            "--workspace-root".into(),
            root.path().join("host").into_os_string(),
            "--workspace-accelerator".into(),
            accelerator().to_string().into(),
            "--workspace-cpus".into(),
            "4".into(),
            "--workspace-memory-mib".into(),
            "16384".into(),
            "--workspace-idle-timeout-secs".into(),
            "2".into(),
        ])?
        .workspace,
    ));
    let (workspace, thread) = control.block_on(workspace_thread(database))?;
    let host = root.path().join(format!("host/{}", workspace.0));
    let request = |tool| WorkspaceRequest {
        tool,
        checkpoint: false,
    };
    let shell = |script: &str| {
        request(WorkspaceTool::Shell(ShellRequest {
            argv: vec!["sh".into(), "-c".into(), script.into()],
            workdir: "/workspace".into(),
            stdin: None,
            tty: false,
            yield_time_ms: None,
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        }))
    };
    let read = |path: &str| request(WorkspaceTool::ReadFile { path: path.into() });
    let hibernated = || -> anyhow::Result<()> {
        let waited = Instant::now();
        loop {
            let pointer = control
                .block_on(database.workspace(workspace))?
                .unwrap()
                .checkpoint_pointer
                .unwrap();
            let save: Value = serde_json::from_slice(
                &control.block_on(store.get_bytes(&ObjectKey::new(pointer.as_str())?))?,
            )?;
            if save["vm"]["kind"] == json!("hibernate") {
                return Ok(());
            }
            anyhow::ensure!(
                waited.elapsed() < timeout,
                "the idle workspace never hibernated"
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    // Whether a QEMU process runs from the workspace's host directory.
    let running = || -> anyhow::Result<bool> {
        let host = host.to_string_lossy().into_owned();
        for entry in std::fs::read_dir("/proc")? {
            let command = std::fs::read(entry?.path().join("cmdline")).unwrap_or_default();
            if String::from_utf8_lossy(&command).contains(&host) {
                return Ok(true);
            }
        }
        Ok(false)
    };
    let mut after = control
        .block_on(database.append_response(thread, None, &json!("hi")))
        .map(|appended| match appended {
            haas::database::Append::Appended(id) => id,
            other => panic!("The thread takes a message: {other:?}"),
        })?;
    let mut ask = |request: &WorkspaceRequest| -> anyhow::Result<WorkspaceResult> {
        let asked = control.block_on(harness_request(database, after, request))?;
        let (answered, result, _) = control.block_on(answer(database, thread, asked, timeout))?;
        after = answered;
        Ok(result)
    };

    let made = ask(&shell(
        "echo saved > old && mkdir locked && chmod 555 locked && ln -s old link",
    ))?;
    assert_eq!(command(made)?.exit_code, Some(0));
    hibernated()?;
    let fetch = |result: WorkspaceResult| -> anyhow::Result<Vec<u8>> {
        let WorkspaceResult::File { key, size } = result else {
            anyhow::bail!("Expected a file, got {result:?}");
        };
        let bytes = control.block_on(store.get_bytes(&ObjectKey::new(key)?))?;
        anyhow::ensure!(bytes.len() as u64 == size);
        Ok(bytes.to_vec())
    };

    // Reads and writes the guest's permissions decide are answered from the saved disk.
    let key = ObjectKey::new(format!("files/{}", uuid::Uuid::new_v4()))?;
    control.block_on(store.put_bytes(&key, Bytes::from_static(b"written offline\n")))?;
    let write = |path: &str| {
        request(WorkspaceTool::WriteFile {
            path: path.into(),
            key: key.as_str().into(),
        })
    };
    assert_eq!(fetch(ask(&read("old"))?)?, b"saved\n");
    assert_eq!(
        ask(&read("/workspace/missing"))?,
        WorkspaceResult::FileError(FileError::Missing)
    );
    assert_eq!(ask(&write("new/deep/file"))?, WorkspaceResult::Written);
    assert_eq!(fetch(ask(&read("new/deep/file"))?)?, b"written offline\n");
    assert_eq!(ask(&write("old"))?, WorkspaceResult::Written);
    assert_eq!(
        ask(&write("locked/file"))?,
        WorkspaceResult::FileError(FileError::PermissionDenied)
    );
    assert_eq!(
        ask(&read("new/deep"))?,
        WorkspaceResult::FileError(FileError::IsDirectory)
    );
    assert!(!running()?, "the hibernated VM stays stopped");

    // A symbolic link needs the guest, which wakes holding every write answered offline.
    assert_eq!(fetch(ask(&read("link"))?)?, b"written offline\n");
    assert!(running()?, "the read woke the VM");
    let listed = ask(&shell("cat new/deep/file old; ls locked"))?;
    assert_eq!(
        command(listed)?.output,
        "written offline\nwritten offline\n"
    );

    service.shutdown_background();
    Ok(())
}

/// Reads the regular file `name` at the root of an offline disk.
async fn offline_read(disk: &OfflineDisk, name: &str) -> anyhow::Result<Vec<u8>> {
    let names = [name.to_owned()];
    let walk = disk.walk(&names).await?;
    let [_, file] = walk.as_slice() else {
        anyhow::bail!("{name} is missing: {walk:?}");
    };
    anyhow::ensure!(
        file.kind == InodeKind::Regular,
        "{name} is a {:?}",
        file.kind
    );
    let copy = tempfile::NamedTempFile::new()?;
    disk.copy_out(&names, file.size, copy.path()).await?;

    Ok(std::fs::read(copy.path())?)
}

async fn workspace_thread(database: &Database) -> anyhow::Result<(WorkspaceId, ThreadId)> {
    let consistency = Consistency {
        model: false,
        external_tool: false,
        workspace: false,
    };
    let Keyed::Created(workspace) = database
        .create_workspace(
            None,
            None,
            &DeviceConfig::default(),
            None,
            consistency,
            None,
        )
        .await?
    else {
        anyhow::bail!("A workspace without a key is always created");
    };
    let thread = NewThread {
        parent_thread_id: None,
        workspace_id: workspace,
        harness: HarnessType::OpenCode,
        system_prompt: None,
        available_tools: json!([]),
        metadata: ThreadMetadata {
            model: "gpt-5".into(),
            name: None,
            agent: None,
            reasoning_effort: None,
            forked_through: None,
            depth: 0,
            model_calls: ModelCaller::Client,
        },
    };
    let Some(Keyed::Created(thread)) = database.create_thread(&thread, None).await? else {
        anyhow::bail!("A thread on a live workspace is created");
    };

    Ok((workspace, thread))
}

/// Commits a workspace request as the harness would, after the log entry `after`.
async fn harness_request(
    database: &Database,
    after: EventId,
    request: &WorkspaceRequest,
) -> anyhow::Result<EventId> {
    let lease = database
        .claim_thread("harness", Duration::from_secs(30))
        .await?
        .ok_or_else(|| anyhow::anyhow!("The thread has work"))?;
    let data = serde_json::to_value(Request::Workspace(request.clone()))?;
    let entry = NewEntry::Request {
        target: Target::Workspace,
        data,
    };
    let Commit::Committed { ids, .. } = lease.commit(after, vec![entry], true).await? else {
        anyhow::bail!("The harness commit failed");
    };

    Ok(ids[0])
}

/// Waits for the workspace's answer to `request`.
async fn answer(
    database: &Database,
    thread: ThreadId,
    request: EventId,
    timeout: Duration,
) -> anyhow::Result<(EventId, WorkspaceResult, CommandTime)> {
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

            tokio::time::sleep(Duration::from_millis(200)).await;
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
