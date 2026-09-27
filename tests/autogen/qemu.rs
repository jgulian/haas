use bytes::Bytes;
use haas::{
    network::{LocalNetworkManager, NetworkManager, NetworkSession},
    vm::{
        CheckpointSlot, Vm, VmDirectory,
        qemu::{Accelerator, Qemu, SshConfig},
    },
};
use serde_json::{Value, json};
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, UdpSocket, UnixStream},
};

#[tokio::test]
async fn rejects_invalid_configuration_before_launch() {
    assert!(
        Qemu::builder("/unused-disk.qcow2")
            .memory_mib(0)
            .spawn(
                "/unused-archive.tar.gz",
                &VmDirectory::new("/unused-invalid-vm"),
                None
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn startup_requires_an_existing_directory_without_a_runtime() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let directory = VmDirectory::new(root.path());
    let runtime = directory.runtime();
    std::fs::create_dir(runtime.path())?;
    std::fs::write(runtime.path().join("keep"), b"retained")?;
    let builder = Qemu::builder(root.path().join("base.qcow2"));

    // Directory validation happens before invoking qemu-img or starting QEMU.
    assert!(
        builder
            .clone()
            .spawn("/unused-archive.tar.gz", &directory, None)
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(runtime.path().join("keep"))?, b"retained");
    assert!(
        builder
            .spawn(
                "/unused-archive.tar.gz",
                &VmDirectory::new(root.path().join("missing")),
                None
            )
            .await
            .is_err()
    );
    assert!(!root.path().join("missing").exists());

    Ok(())
}

/// Run explicitly with HAAS_QEMU_IMAGE set to the qemu-image output directory.
#[tokio::test]
#[ignore = "requires QEMU, prepared Alpine image, and several minutes"]
async fn real_checkpoint_lifecycle() -> anyhow::Result<()> {
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let root = tempfile::tempdir()?;
    let archive = empty_archive(root.path())?;
    let original = vm_directory(root.path(), "original")?;

    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(accelerator())
        .spawn(&archive, &original, None)
        .await?;
    vm.wait_until_ready().await?;

    let init = vm.exec("echo before > /home/haas/checkpoint-value; nohup sleep 99999 >/tmp/sleeper.log 2>&1 </dev/null & echo $! > /home/haas/sleeper-pid").await?;
    assert!(init.success(), "{}", init.stderr);
    let distribution = vm.exec("cat /etc/os-release").await?;
    if distribution.stdout.contains("ID=alpine") {
        let root = vm.exec("doas -n id -u").await?;
        assert!(root.success(), "{}", root.stderr);
        assert_eq!(root.stdout.trim(), "0");
    }

    eprintln!("persisting");
    vm.persist(CheckpointSlot::One, 1).await?;
    assert!(
        vm.exec("echo after > /home/haas/checkpoint-value")
            .await?
            .success()
    );
    // Occupied slots must be rejected without disturbing the source.
    assert!(vm.persist(CheckpointSlot::One, 2).await.is_err());
    vm.persist(CheckpointSlot::Two, 2).await?;
    let (os, workspace) = chains(&original, CheckpointSlot::Two)?;
    assert_eq!((os.len(), workspace.len()), (2, 2));

    eprintln!("recovering a copy of the persist checkpoint while the original keeps running");
    let clone = vm_directory(root.path(), "clone")?;
    host(
        Command::new("cp")
            .args(["-a", "--sparse=always"])
            .arg(original.path().join("image"))
            .arg(original.path().join("disks"))
            .arg(original.slot(CheckpointSlot::One).path())
            .arg(clone.path()),
    )?;
    let restored = Qemu::restore(&clone, CheckpointSlot::One, None).await?;
    restored.wait_until_ready().await?;

    let check = restored
        .exec("cat /home/haas/checkpoint-value; kill -0 $(cat /home/haas/sleeper-pid)")
        .await?;
    assert!(check.success(), "{}", check.stderr);
    assert_eq!(check.stdout.trim(), "before");
    assert_eq!(
        vm.exec("cat /home/haas/checkpoint-value")
            .await?
            .stdout
            .trim(),
        "after"
    );
    // A hibernation into an occupied slot leaves the source running.
    assert!(restored.hibernate(CheckpointSlot::One, 2).await.is_err());
    assert!(
        restored
            .exec("echo hibernated > /home/haas/checkpoint-value")
            .await?
            .success()
    );
    eprintln!("hibernating restored instance");
    restored.hibernate(CheckpointSlot::Two, 2).await?;
    let (os, workspace) = chains(&clone, CheckpointSlot::Two)?;
    assert_eq!((os.len(), workspace.len()), (1, 1));
    assert_eq!(workspace[0].extension().unwrap(), "raw");
    // Guest operations resume CPUs a hibernation left stopped for a caller that went away.
    assert!(restored.exec("true").await?.success());
    restored.kill().await?;

    // Restoring writes to a new overlay, so the same checkpoint restores repeatedly.
    for _ in 0..2 {
        std::fs::remove_dir_all(clone.runtime().path())?;
        let resumed = Qemu::restore(&clone, CheckpointSlot::Two, None).await?;
        resumed.wait_until_ready().await?;
        assert_eq!(
            resumed
                .exec("cat /home/haas/checkpoint-value")
                .await?
                .stdout
                .trim(),
            "hibernated"
        );
        assert!(
            resumed
                .exec("kill -0 $(cat /home/haas/sleeper-pid) && echo changed > /home/haas/checkpoint-value")
                .await?
                .success()
        );
        resumed.kill().await?;
    }
    assert_eq!(chains(&clone, CheckpointSlot::Two)?, (os, workspace));

    eprintln!("recovering the original after it dies while running");
    assert!(
        vm.exec("echo lost > /home/haas/checkpoint-value && sync")
            .await?
            .success()
    );
    vm.kill().await?;
    std::fs::remove_dir_all(original.runtime().path())?;
    let recovered = Qemu::restore(&original, CheckpointSlot::Two, None).await?;
    recovered.wait_until_ready().await?;
    let check = recovered
        .exec("cat /home/haas/checkpoint-value; kill -0 $(cat /home/haas/sleeper-pid)")
        .await?;
    assert!(check.success(), "{}", check.stderr);
    assert_eq!(check.stdout.trim(), "after");
    recovered.kill().await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU and HAAS_QEMU_IMAGE"]
async fn socket_network_guest_round_trip_and_restore() -> anyhow::Result<()> {
    async fn exchange_arp(vm: &Qemu, session: &mut NetworkSession) -> anyhow::Result<()> {
        let guest = vm.exec("doas -n ip neigh flush dev eth1; ping -c 1 -W 2 192.0.2.1 >/dev/null 2>&1; ip neigh show 192.0.2.1 dev eth1");
        let relay = async {
            loop {
                let frame = session
                    .outbound
                    .recv()
                    .await
                    .ok_or_else(|| anyhow::anyhow!("Guest packet stream closed"))?;
                if frame.len() < 42
                    || frame[12..14] != [8, 6]
                    || frame[20..22] != [0, 1]
                    || frame[38..42] != [192, 0, 2, 1]
                {
                    continue;
                }
                let mut reply = vec![0; 42];
                reply[..6].copy_from_slice(&frame[6..12]);
                reply[6..12].copy_from_slice(&[2, 0, 0, 0, 0, 1]);
                reply[12..20].copy_from_slice(&frame[12..20]);
                reply[20..22].copy_from_slice(&[0, 2]);
                reply[22..28].copy_from_slice(&[2, 0, 0, 0, 0, 1]);
                reply[28..32].copy_from_slice(&[192, 0, 2, 1]);
                reply[32..38].copy_from_slice(&frame[22..28]);
                reply[38..42].copy_from_slice(&frame[28..32]);
                session.inbound.send(Bytes::from(reply)).await?;
                return Ok::<_, anyhow::Error>(());
            }
        };
        let (output, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::try_join!(guest, relay)
        })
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
    let archive = empty_archive(root.path())?;
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let directory = vm_directory(root.path(), "vm")?;
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let mut session = sessions.recv().await.unwrap();
    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(accelerator())
        .memory_mib(512)
        .cpus(1)
        .spawn(&archive, &directory, Some(manager.attach(id).await?))
        .await?;
    vm.wait_until_ready().await?;
    let boot = tokio::time::timeout(Duration::from_secs(120), vm.exec(
        "while [ ! -f /var/lib/cloud/instance/boot-finished ]; do sleep 1; done; ip -4 addr show dev eth1 | grep -q '192.0.2.2/24'"
    )).await??;
    anyhow::ensure!(
        boot.success(),
        "Guest image must configure the relay NIC at boot: {}",
        boot.stderr
    );
    exchange_arp(&vm, &mut session).await?;
    vm.persist(CheckpointSlot::One, 1).await?;
    exchange_arp(&vm, &mut session).await?;

    vm.hibernate(CheckpointSlot::Two, 2).await?;
    vm.kill().await?;
    std::fs::remove_dir_all(directory.runtime().path())?;
    assert!(
        Qemu::restore(&directory, CheckpointSlot::Two, None)
            .await
            .is_err()
    );
    assert!(!directory.runtime().path().exists());
    let restored = Qemu::restore(
        &directory,
        CheckpointSlot::Two,
        Some(manager.attach(id).await?),
    )
    .await?;
    restored.wait_until_ready().await?;
    exchange_arp(&restored, &mut session).await?;
    restored.kill().await?;
    let _attachment = manager.attach(id).await?;
    manager.close(id).await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU and a freshly generated HAAS_QEMU_IMAGE"]
async fn socket_network_tcp_download() -> anyhow::Result<()> {
    // Discover a host address reachable through the guest's data-NIC route.
    let probe = UdpSocket::bind("0.0.0.0:0").await?;
    probe.connect("192.0.2.1:80").await?;
    let host = probe.local_addr()?.ip();
    let listener = TcpListener::bind((host, 0)).await?;
    let port = listener.local_addr()?.port();
    let body = "relay-data-0123456789\n".repeat(16384);
    let expected = body.clone();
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
    let root = tempfile::tempdir()?;
    let archive = empty_archive(root.path())?;
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let relay = tokio::spawn(sessions.recv().await.unwrap().run());
    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(accelerator())
        .memory_mib(512)
        .cpus(1)
        .spawn(
            &archive,
            &vm_directory(root.path(), "vm")?,
            Some(manager.attach(id).await?),
        )
        .await?;
    // Wait for cloud-init: SSH readiness alone does not imply boot setup is finished.
    tokio::time::timeout(Duration::from_secs(240), async {
        loop {
            if let Ok(output) = vm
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
    let startup = vm.exec("ip -4 route get 198.51.100.10 ipproto tcp; test -x /etc/local.d/haas-network.start; test -e /etc/runlevels/default/local").await?;
    anyhow::ensure!(
        startup.success() && startup.stdout.contains("dev eth1"),
        "startup routing missing: {} {}",
        startup.stdout,
        startup.stderr
    );
    vm.wait_until_ready().await?;
    let routes = vm.exec("ip -4 route get 198.51.100.10 ipproto tcp; ip -4 route get 203.0.113.10 ipproto tcp; ip -4 route get 198.51.100.10 ipproto udp; ip -4 route get 10.0.2.2 from 10.0.2.15 ipproto tcp; ip -4 rule show").await?;
    anyhow::ensure!(routes.success(), "{}", routes.stderr);
    let lines: Vec<_> = routes
        .stdout
        .lines()
        .filter(|line| !line.trim_start().starts_with("cache"))
        .collect();
    assert!(
        lines[0].contains("dev eth1") && lines[0].contains("src 192.0.2.2"),
        "{}",
        routes.stdout
    );
    assert!(lines[1].contains("dev eth1"), "{}", routes.stdout);
    assert!(lines[2].contains("dev eth0"), "{}", routes.stdout);
    assert!(lines[3].contains("dev eth0"), "{}", routes.stdout);
    assert_eq!(
        routes
            .stdout
            .lines()
            .filter(|line| line.starts_with("100:"))
            .count(),
        1
    );
    assert_eq!(
        routes
            .stdout
            .lines()
            .filter(|line| line.starts_with("110:"))
            .count(),
        1
    );
    let dns = vm.exec("nslookup example.com 10.0.2.3").await?;
    anyhow::ensure!(
        dns.success(),
        "DNS fallback failed: {} {}",
        dns.stdout,
        dns.stderr
    );
    let result = tokio::time::timeout(
        Duration::from_secs(45),
        vm.exec(&format!("wget -q -O - http://{host}:{port}/payload")),
    )
    .await??;
    anyhow::ensure!(result.success(), "{}", result.stderr);
    assert_eq!(result.stdout, expected);
    server.await??;
    vm.kill().await?;
    manager.close(id).await?;
    relay.await??;
    Ok(())
}

/// A VM directory long enough that `<runtime>/qmp.sock` alone exceeds the 108-byte
/// `sockaddr_un.sun_path` limit, which used to make QMP startup time out misleadingly.
#[tokio::test]
#[ignore = "requires QEMU and a freshly generated HAAS_QEMU_IMAGE"]
async fn boots_with_a_runtime_directory_path_longer_than_a_unix_socket_path() -> anyhow::Result<()>
{
    let root = tempfile::tempdir()?;
    let archive = empty_archive(root.path())?;
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let long_name = "runtime-directory-padding-".to_string() + &"x".repeat(100);
    let directory = vm_directory(root.path(), &long_name)?;
    assert!(
        directory
            .runtime()
            .path()
            .join("qmp.sock")
            .as_os_str()
            .len()
            > 108
    );

    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(accelerator())
        .memory_mib(512)
        .cpus(1)
        .spawn(&archive, &directory, None)
        .await?;
    vm.wait_until_ready().await?;
    assert!(vm.exec("true").await?.success());
    vm.persist(CheckpointSlot::One, 1).await?;
    vm.kill().await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU and a freshly generated HAAS_QEMU_IMAGE"]
async fn image_boot_without_network_attachment() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let archive = empty_archive(root.path())?;
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(accelerator())
        .memory_mib(512)
        .cpus(1)
        .spawn(&archive, &vm_directory(root.path(), "vm")?, None)
        .await?;
    vm.wait_until_ready().await?;
    let output = tokio::time::timeout(Duration::from_secs(120), vm.exec(
        "while [ ! -f /var/lib/cloud/instance/boot-finished ]; do sleep 1; done; test -x /etc/local.d/haas-network.start && test ! -d /sys/class/net/eth1 && doas -n /etc/local.d/haas-network.start && ! ip -4 rule show | grep -q '^110:'"
    )).await??;
    anyhow::ensure!(output.success(), "{} {}", output.stdout, output.stderr);
    vm.kill().await?;

    Ok(())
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

fn accelerator() -> Accelerator {
    match std::env::var("HAAS_QEMU_ACCELERATOR").as_deref() {
        Ok("kvm") => Accelerator::Kvm,
        _ => Accelerator::Tcg,
    }
}

/// The OS and workspace disk chains a slot's manifest names, base first.
fn chains(
    directory: &VmDirectory,
    slot: CheckpointSlot,
) -> anyhow::Result<(Vec<PathBuf>, Vec<PathBuf>)> {
    let manifest: Value = serde_json::from_slice(&std::fs::read(directory.slot(slot).manifest())?)?;
    let chain = |disk: &str| -> Vec<PathBuf> {
        manifest["disks"][disk]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| directory.path().join("disks").join(name.as_str().unwrap()))
            .collect()
    };

    Ok((chain("os"), chain("workspace")))
}

fn vm_directory(root: &Path, name: &str) -> anyhow::Result<VmDirectory> {
    let directory = VmDirectory::new(root.join(name));
    std::fs::create_dir(directory.path())?;

    Ok(directory)
}

fn empty_archive(directory: &Path) -> anyhow::Result<PathBuf> {
    let archive = directory.join("workspace.tar.gz");
    host(
        Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .args(["-T", "/dev/null"]),
    )?;

    Ok(archive)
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

/// Requires qemu-img, mkfs.ext4, e2fsck and debugfs on the host.
#[tokio::test]
#[ignore = "requires QEMU, HAAS_QEMU_IMAGE with qemu-guest-agent, and e2fsprogs"]
async fn hibernation_disk_is_consistent_offline_and_failures_thaw() -> anyhow::Result<()> {
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let root = tempfile::tempdir()?;
    let archive = empty_archive(root.path())?;
    let directory = vm_directory(root.path(), "vm")?;
    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(accelerator())
        .spawn(&archive, &directory, None)
        .await?;
    vm.wait_until_ready().await?;

    // Multifd needs a multi-channel transport, so the exec: migration fails after the freeze.
    let multifd = |state| json!({ "capabilities": [{ "capability": "multifd", "state": state }] });
    qmp(&vm, "migrate-set-capabilities", multifd(true)).await?;
    let failed = directory.slot(CheckpointSlot::One);
    assert!(vm.hibernate(CheckpointSlot::One, 1).await.is_err());
    assert!(!failed.manifest().exists());
    qmp(&vm, "migrate-set-capabilities", multifd(false)).await?;
    let thawed = vm
        .exec_with_input(
            "echo thawed > /home/haas/thawed && sync",
            &[],
            Some(Duration::from_secs(60)),
        )
        .await?;
    assert!(thawed.success(), "{}", thawed.stderr);

    // Deliberately unsynced: the checkpoint itself must flush it.
    let written = vm
        .exec("echo offline-value > /home/haas/offline-value && echo workspace-value > /workspace/value")
        .await?;
    assert!(written.success(), "{}", written.stderr);
    vm.hibernate(CheckpointSlot::Two, 1).await?;
    vm.kill().await?;
    let (os, workspace) = chains(&directory, CheckpointSlot::Two)?;
    assert_eq!((os.len(), workspace.len()), (1, 1));

    // The Alpine cloud image puts its ext4 root on the whole disk, without a partition table.
    let raw = root.path().join("disk.raw");
    host(
        Command::new("qemu-img")
            .args(["convert", "-O", "raw"])
            .arg(&os[0])
            .arg(&raw),
    )?;
    host(Command::new("e2fsck").arg("-fn").arg(&raw))?;
    let contents = host(
        Command::new("debugfs")
            .args(["-R", "cat /home/haas/offline-value"])
            .arg(&raw),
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
