use haas::workspace::qemu::{Accelerator, IcountConfig, Qemu};

#[tokio::test]
async fn rejects_invalid_configuration_before_launch() {
    assert!(
        Qemu::builder()
            .memory_mib(0)
            .spawn("/unused-invalid-vm")
            .await
            .is_err()
    );
    assert!(
        Qemu::builder()
            .icount(IcountConfig {
                shift: 11,
                sleep: false
            })
            .spawn("/unused-invalid-vm")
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
            .spawn("/unused-invalid-vm")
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
    assert!(builder.clone().spawn(&existing).await.is_err());
    assert_eq!(std::fs::read(existing.join("keep"))?, b"retained");
    assert!(
        builder
            .spawn(root.path().join("missing/runtime"))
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
        .spawn(checkpoints.path().join("initial-runtime"))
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

    let resumed = Qemu::restore(next, checkpoints.path().join("resumed-runtime")).await?;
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
