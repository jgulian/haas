use bytes::Bytes;
use haas::{
    network::{LocalNetworkManager, NetworkManager, NetworkSession},
    workspace::{Accelerator, Qemu, SshConfig, Vm},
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
            .spawn("/unused-archive.tar.gz", "/unused-invalid-vm", None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn startup_requires_a_new_directory_under_an_existing_parent() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let existing = root.path().join("existing");
    std::fs::create_dir(&existing)?;
    std::fs::write(existing.join("keep"), b"retained")?;
    let builder = Qemu::builder(root.path().join("base.qcow2"));

    // Directory validation happens before invoking qemu-img or starting QEMU.
    assert!(
        builder
            .clone()
            .spawn("/unused-archive.tar.gz", &existing, None)
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(existing.join("keep"))?, b"retained");
    assert!(
        builder
            .spawn(
                "/unused-archive.tar.gz",
                root.path().join("missing/runtime"),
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
    let checkpoints = tempfile::tempdir()?;
    let archive = empty_archive(checkpoints.path())?;

    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(Accelerator::Tcg)
        .spawn(&archive, checkpoints.path().join("initial-runtime"), None)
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
    let checkpoint = checkpoints.path().join("first.vmckpt");
    vm.persist(&checkpoint).await?;
    assert!(
        vm.exec("echo after > /home/haas/checkpoint-value")
            .await?
            .success()
    );
    // Existing destinations must be rejected without disturbing the source.
    assert!(vm.persist(&checkpoint).await.is_err());
    eprintln!("restoring while original continues running");
    let restore_dir = checkpoints.path().join("restored-runtime");
    let restored = Qemu::restore(&checkpoint, &restore_dir).await?;
    assert_eq!(restored.runtime_path(), restore_dir.canonicalize()?);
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
    // A hibernation that cannot publish leaves the source running.
    assert!(restored.hibernate(&checkpoint).await.is_err());
    assert!(
        restored
            .exec("echo hibernated > /home/haas/checkpoint-value")
            .await?
            .success()
    );
    eprintln!("hibernating restored instance");
    let next = checkpoints.path().join("second.vmckpt");
    restored.hibernate(&next).await?;
    // Guest operations resume CPUs a hibernation left stopped for a caller that went away.
    assert!(restored.exec("true").await?.success());
    restored.kill().await?;

    let resumed = Qemu::restore(&next, &checkpoints.path().join("resumed-runtime")).await?;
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
            .exec("kill -0 $(cat /home/haas/sleeper-pid)")
            .await?
            .success()
    );
    resumed.kill().await?;
    assert!(vm.exec("true").await?.success());
    vm.kill().await?;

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
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let mut session = sessions.recv().await.unwrap();
    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(Accelerator::Tcg)
        .memory_mib(512)
        .cpus(1)
        .spawn(
            &archive,
            root.path().join("original"),
            Some(manager.attach(id).await?),
        )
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
    assert!(vm.persist(&root.path().join("clone")).await.is_err());

    let checkpoint = root.path().join("checkpoint");
    vm.hibernate(&checkpoint).await?;
    vm.kill().await?;
    assert!(
        Qemu::restore_with_attachment(&checkpoint, &root.path().join("missing-attachment"), None)
            .await
            .is_err()
    );
    assert!(!root.path().join("missing-attachment").exists());
    let restored = Qemu::restore_with_attachment(
        &checkpoint,
        &root.path().join("restored"),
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
        .accelerator(Accelerator::Tcg)
        .memory_mib(512)
        .cpus(1)
        .spawn(
            &archive,
            root.path().join("vm"),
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

/// A work directory long enough that `<work_dir>/qmp.sock` alone exceeds the 108-byte
/// `sockaddr_un.sun_path` limit, which used to make QMP startup time out misleadingly.
#[tokio::test]
#[ignore = "requires QEMU and a freshly generated HAAS_QEMU_IMAGE"]
async fn boots_with_a_runtime_directory_path_longer_than_a_unix_socket_path() -> anyhow::Result<()>
{
    let root = tempfile::tempdir()?;
    let archive = empty_archive(root.path())?;
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let long_name = "runtime-directory-padding-".to_string() + &"x".repeat(100);
    let work_dir = root.path().join(long_name);
    assert!(work_dir.join("qmp.sock").as_os_str().len() > 108);

    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(Accelerator::Tcg)
        .memory_mib(512)
        .cpus(1)
        .spawn(&archive, work_dir, None)
        .await?;
    vm.wait_until_ready().await?;
    assert!(vm.exec("true").await?.success());
    vm.persist(&root.path().join("checkpoint")).await?;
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
        .accelerator(Accelerator::Tcg)
        .memory_mib(512)
        .cpus(1)
        .spawn(&archive, root.path().join("vm"), None)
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

/// Requires qemu-img, mkfs.ext4, e2fsck and debugfs on the host; set HAAS_QEMU_ACCELERATOR=kvm to use KVM.
#[tokio::test]
#[ignore = "requires QEMU, HAAS_QEMU_IMAGE with qemu-guest-agent, and e2fsprogs"]
async fn hibernation_disk_is_consistent_offline_and_failures_thaw() -> anyhow::Result<()> {
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let accelerator = match std::env::var("HAAS_QEMU_ACCELERATOR").as_deref() {
        Ok("kvm") => Accelerator::Kvm,
        _ => Accelerator::Tcg,
    };
    let root = tempfile::tempdir()?;
    let archive = empty_archive(root.path())?;
    let vm = Qemu::builder(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(accelerator)
        .spawn(&archive, root.path().join("runtime"), None)
        .await?;
    vm.wait_until_ready().await?;

    // Multifd needs a multi-channel transport, so the exec: migration fails after the freeze.
    let multifd = |state| json!({ "capabilities": [{ "capability": "multifd", "state": state }] });
    qmp(&vm, "migrate-set-capabilities", multifd(true)).await?;
    let failed = root.path().join("failed.vmckpt");
    assert!(vm.hibernate(&failed).await.is_err());
    assert!(!failed.exists());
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
    let checkpoint = root.path().join("checkpoint");
    vm.hibernate(&checkpoint).await?;
    vm.kill().await?;

    // The Alpine cloud image puts its ext4 root on the whole disk, without a partition table.
    let raw = root.path().join("disk.raw");
    host(
        Command::new("qemu-img")
            .args(["convert", "-O", "raw"])
            .arg(checkpoint.join("disk.qcow2"))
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
    let workspace = checkpoint.join("workspace.raw");
    let metadata = std::fs::metadata(&workspace)?;
    let allocated = metadata.blocks() * 512;
    eprintln!(
        "checkpoint workspace.raw: {} logical bytes, {allocated} allocated bytes",
        metadata.len()
    );
    assert!(
        allocated * 16 < metadata.len(),
        "workspace disk is not sparse"
    );
    host(Command::new("e2fsck").arg("-fn").arg(&workspace))?;
    let contents = host(
        Command::new("debugfs")
            .args(["-R", "cat /value"])
            .arg(&workspace),
    )?;
    assert_eq!(contents, "workspace-value\n");

    Ok(())
}
