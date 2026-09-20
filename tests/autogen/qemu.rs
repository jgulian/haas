use haas::workspace::qemu::{Accelerator, IcountConfig, Qemu};

#[tokio::test]
async fn rejects_invalid_configuration_before_launch() {
    assert!(
        Qemu::builder()
            .memory_mib(0)
            .spawn("/unused-invalid-vm", None)
            .await
            .is_err()
    );
    assert!(
        Qemu::builder()
            .icount(IcountConfig {
                shift: 11,
                sleep: false
            })
            .spawn("/unused-invalid-vm", None)
            .await
            .is_err()
    );
    assert!(
        Qemu::builder()
            .icount(IcountConfig {
                shift: 0,
                sleep: false
            })
            .accelerator(Accelerator::Kvm)
            .spawn("/unused-invalid-vm", None)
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
    let builder = Qemu::builder().disk(root.path().join("base.qcow2"));

    // Directory validation happens before invoking qemu-img or starting QEMU.
    assert!(builder.clone().spawn(&existing, None).await.is_err());
    assert_eq!(std::fs::read(existing.join("keep"))?, b"retained");
    assert!(
        builder
            .spawn(root.path().join("missing/runtime"), None)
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
    use haas::workspace::qemu::SshConfig;
    use std::{path::PathBuf, time::Duration};
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let checkpoints = tempfile::tempdir()?;

    let mut builder = Qemu::builder()
        .disk(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(Accelerator::Tcg);
    if std::env::var_os("HAAS_QEMU_ICOUNT").is_some() {
        let cpus = std::env::var("HAAS_QEMU_CPUS")
            .unwrap_or_else(|_| "2".into())
            .parse()?;
        builder = builder.cpus(cpus).icount(IcountConfig {
            shift: 0,
            sleep: false,
        });
    }

    let vm = builder
        .spawn(checkpoints.path().join("initial-runtime"), None)
        .await?;
    eprintln!("original booting on {}", vm.ssh_port());
    vm.wait_until_ready(Duration::from_secs(240)).await?;

    let init = vm.exec("echo before > /home/haas/checkpoint-value; nohup sleep 99999 >/tmp/sleeper.log 2>&1 </dev/null & echo $! > /home/haas/sleeper-pid").await?;
    assert!(init.success(), "{}", init.stderr);
    let distribution = vm.exec("cat /etc/os-release").await?;
    if distribution.stdout.contains("ID=alpine") {
        let root = vm.exec("doas -n id -u").await?;
        assert!(root.success(), "{}", root.stderr);
        assert_eq!(root.stdout.trim(), "0");
    }

    eprintln!("persisting");
    let checkpoint = vm.persist(checkpoints.path().join("first.vmckpt")).await?;
    assert!(
        vm.exec("echo after > /home/haas/checkpoint-value")
            .await?
            .success()
    );
    // Existing destinations must be rejected without disturbing the source.
    assert!(vm.persist(&checkpoint).await.is_err());
    eprintln!("restoring while original continues running");
    let restore_dir = checkpoints.path().join("restored-runtime");
    let restored =
        <Qemu as haas::workspace::vm::Vm>::restore(checkpoint.as_ref(), &restore_dir).await?;
    assert_eq!(restored.runtime_path(), restore_dir.canonicalize()?);
    assert_ne!(restored.ssh_port(), vm.ssh_port());
    restored.wait_until_ready(Duration::from_secs(120)).await?;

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
    if std::env::var_os("HAAS_QEMU_ICOUNT").is_some() {
        eprintln!("guest virtual time: {:?}", restored.virtual_time().await?);
    } else {
        assert!(restored.virtual_time().await.is_err());
    }
    assert!(
        restored
            .exec("echo hibernated > /home/haas/checkpoint-value")
            .await?
            .success()
    );
    eprintln!("hibernating restored instance");
    let next = restored
        .hibernate(checkpoints.path().join("second.vmckpt"))
        .await?;

    let resumed = Qemu::restore(next, checkpoints.path().join("resumed-runtime"), None).await?;
    resumed.wait_until_ready(Duration::from_secs(120)).await?;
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
    resumed.shutdown().await?;
    assert!(vm.exec("true").await?.success());
    vm.kill().await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU and HAAS_QEMU_IMAGE"]
async fn socket_network_guest_round_trip_and_restore() -> anyhow::Result<()> {
    use bytes::Bytes;
    use haas::{
        network::{LocalNetworkManager, NetworkManager, NetworkSession},
        workspace::qemu::SshConfig,
    };
    use std::{path::PathBuf, time::Duration};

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
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let mut session = sessions.recv().await.unwrap();
    let vm = Qemu::builder()
        .disk(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(Accelerator::Tcg)
        .memory_mib(512)
        .cpus(1)
        .spawn(
            root.path().join("original"),
            Some(manager.attach(id).await?),
        )
        .await?;
    vm.wait_until_ready(Duration::from_secs(240)).await?;
    let boot = tokio::time::timeout(Duration::from_secs(120), vm.exec(
        "while [ ! -f /var/lib/cloud/instance/boot-finished ]; do sleep 1; done; ip -4 addr show dev eth1 | grep -q '192.0.2.2/24'"
    )).await??;
    anyhow::ensure!(
        boot.success(),
        "Guest image must configure the relay NIC at boot: {}",
        boot.stderr
    );
    exchange_arp(&vm, &mut session).await?;
    assert!(vm.persist(root.path().join("clone")).await.is_err());

    let checkpoint = vm.hibernate(root.path().join("checkpoint")).await?;
    assert!(
        Qemu::restore(&checkpoint, root.path().join("missing-attachment"), None)
            .await
            .is_err()
    );
    assert!(!root.path().join("missing-attachment").exists());
    let restored = Qemu::restore(
        &checkpoint,
        root.path().join("restored"),
        Some(manager.attach(id).await?),
    )
    .await?;
    restored.wait_until_ready(Duration::from_secs(120)).await?;
    exchange_arp(&restored, &mut session).await?;
    restored.kill().await?;
    let _attachment = manager.attach(id).await?;
    manager.close(id).await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires QEMU and a freshly generated HAAS_QEMU_IMAGE"]
async fn socket_network_tcp_download() -> anyhow::Result<()> {
    use haas::{
        network::{LocalNetworkManager, NetworkManager},
        workspace::qemu::SshConfig,
    };
    use std::{path::PathBuf, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, UdpSocket},
    };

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
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let relay = tokio::spawn(sessions.recv().await.unwrap().run());
    let vm = Qemu::builder()
        .disk(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(Accelerator::Tcg)
        .memory_mib(512)
        .cpus(1)
        .spawn(root.path().join("vm"), Some(manager.attach(id).await?))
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
    vm.wait_until_ready(Duration::from_secs(30)).await?;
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
        vm.exec(format!("wget -q -O - http://{host}:{port}/payload")),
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

#[tokio::test]
#[ignore = "requires QEMU and a freshly generated HAAS_QEMU_IMAGE"]
async fn image_boot_without_network_attachment() -> anyhow::Result<()> {
    use haas::workspace::qemu::SshConfig;
    use std::{path::PathBuf, time::Duration};

    let root = tempfile::tempdir()?;
    let image = PathBuf::from(std::env::var("HAAS_QEMU_IMAGE")?);
    let vm = Qemu::builder()
        .disk(image.join("base.qcow2"))
        .seed(image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(Accelerator::Tcg)
        .memory_mib(512)
        .cpus(1)
        .spawn(root.path().join("vm"), None)
        .await?;
    vm.wait_until_ready(Duration::from_secs(240)).await?;
    let output = tokio::time::timeout(Duration::from_secs(120), vm.exec(
        "while [ ! -f /var/lib/cloud/instance/boot-finished ]; do sleep 1; done; test -x /etc/local.d/haas-network.start && test ! -d /sys/class/net/eth1 && doas -n /etc/local.d/haas-network.start && ! ip -4 rule show | grep -q '^110:'"
    )).await??;
    anyhow::ensure!(output.success(), "{} {}", output.stdout, output.stderr);
    vm.kill().await?;

    Ok(())
}
