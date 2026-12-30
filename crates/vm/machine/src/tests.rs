use std::future::pending;
use std::num::{NonZeroU16, NonZeroU32};
use std::path::Path;
use std::time::Duration;

use domain::shell::{CommandOutput, GuestCommand};
use domain::{Domain, DomainMetadata, DomainState, DriveError};
use file_store::local::LocalFileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use qemu::{QemuSpecification, QemuVm};
use sandbox::{SandboxSpecification, SandboxVm};
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::{Control, Machine, SessionInstance, TestingCapability};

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

macro_rules! define_domain_tests {
    ($($test:ident),* $(,)?) => {
        // Only full VMs can drop the guest kernel's page cache.
        define_vm_tests!($($test,)* a_restored_guest_finds_its_files_where_it_left_them);

        /// These need root, cgroup v2, loop mounts and CRIU, so run them only
        /// on a disposable worker.
        mod sandbox_vm {
            use super::*;
            $(
                #[tokio::test]
                #[ignore = "needs a disposable CRIU worker"]
                async fn $test() {
                    super::$test::<SandboxVm>(sandbox_specification()).await;
                }
            )*
        }
    };
}

define_domain_tests!(
    a_checkpoint_pauses_the_domain_until_it_resumes,
    a_file_put_on_the_drive_before_boot_is_in_the_guest,
    a_file_the_guest_writes_is_on_the_drive_after_shutdown,
    a_guest_without_a_nameserver_can_look_its_own_name_up,
    reading_a_file_the_drive_doesnt_have_is_not_found,
    a_cancelled_background_task_has_its_machine_until_it_ends,
);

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

fn sandbox_specification() -> SandboxSpecification {
    SandboxSpecification {
        image: testing::alpine(),
        disk_gib: NonZeroU32::MIN,
    }
}

async fn run_shell<D: Domain>(vm: &D, argv: &[&str]) -> CommandOutput {
    let shell = vm.shell().await;
    let mut shell = shell.lock().await;

    shell.run(&GuestCommand::new(argv)).await.unwrap()
}

async fn a_checkpoint_pauses_the_domain_until_it_resumes<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let vm = D::create(specification, scratch.path()).await.unwrap();
    vm.boot().await.unwrap();

    vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    let paused = vm.metadata().await.unwrap();
    vm.resume().await.unwrap();
    let wrote = run_shell(&vm, &["sh", "-c", "echo hi > /root/notes.txt && sync"]).await;
    vm.checkpoint_and_pause("next", &file_store).await.unwrap();
    vm.resume().await.unwrap();
    let running = vm.metadata().await.unwrap();
    vm.shutdown(true).await.unwrap();

    assert_eq!(
        paused,
        DomainMetadata {
            state: DomainState { paused: true }
        }
    );
    assert_eq!(
        running,
        DomainMetadata {
            state: DomainState { paused: false }
        }
    );
    assert_eq!((wrote.output.as_str(), wrote.exit_code), ("", 0));
}

async fn a_restored_guest_finds_its_files_where_it_left_them<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let vm = D::create(specification.clone(), scratch.path())
        .await
        .unwrap();
    vm.boot().await.unwrap();
    // A domain may build a save on the one before it, so the restore is from the
    // second.
    vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    vm.resume().await.unwrap();
    let write = "echo disk > /root/disk.txt && sync && echo memory > /root/memory.txt";
    let wrote = run_shell(&vm, &["sh", "-c", write]).await;
    assert_eq!(wrote.exit_code, 0);
    let save = vm.checkpoint_and_pause("next", &file_store).await.unwrap();
    vm.shutdown(true).await.unwrap();

    let restored = testing::scratch();
    let vm = D::restore(specification, &save, "next", &file_store, restored.path())
        .await
        .unwrap();
    vm.resume().await.unwrap();
    // Dropping the clean pages reads disk.txt from the restored disk. memory.txt
    // was never written out, so only the restored RAM has it.
    let dropped = run_shell(&vm, &["sh", "-c", "echo 3 > /proc/sys/vm/drop_caches"]).await;
    assert_eq!(dropped.exit_code, 0);
    let read = run_shell(&vm, &["cat", "/root/disk.txt", "/root/memory.txt"]).await;
    vm.shutdown(true).await.unwrap();

    assert_eq!(
        (read.output.as_str(), read.exit_code),
        ("disk\nmemory\n", 0)
    );
}

async fn a_file_put_on_the_drive_before_boot_is_in_the_guest<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, scratch.path()).await.unwrap();
    vm.drive()
        .unwrap()
        .write(Path::new("/root/note.txt"), b"from the host")
        .unwrap();

    vm.boot().await.unwrap();
    let read = run_shell(&vm, &["cat", "/root/note.txt"]).await;
    vm.shutdown(true).await.unwrap();

    assert_eq!((read.output.as_str(), read.exit_code), ("from the host", 0));
}

async fn a_file_the_guest_writes_is_on_the_drive_after_shutdown<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, scratch.path()).await.unwrap();
    vm.boot().await.unwrap();
    let wrote = run_shell(&vm, &["sh", "-c", "echo from the guest > /root/note.txt"]).await;

    vm.shutdown(false).await.unwrap();
    let read = vm
        .drive()
        .unwrap()
        .read(Path::new("/root/note.txt"))
        .unwrap();

    assert_eq!((wrote.output.as_str(), wrote.exit_code), ("", 0));
    assert_eq!(read, b"from the guest\n");
}

async fn a_guest_without_a_nameserver_can_look_its_own_name_up<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let vm = D::create(specification, scratch.path()).await.unwrap();
    vm.boot().await.unwrap();

    let lookup = "import socket; print(socket.gethostbyname(socket.gethostname()))";
    let looked_up = run_shell(&vm, &["python3", "-c", lookup]).await;
    vm.shutdown(true).await.unwrap();

    assert_eq!(
        (looked_up.output.as_str(), looked_up.exit_code),
        ("127.0.0.1\n", 0)
    );
}

async fn reading_a_file_the_drive_doesnt_have_is_not_found<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, scratch.path()).await.unwrap();

    let read = vm.drive().unwrap().read(Path::new("/root/missing.txt"));
    vm.shutdown(true).await.unwrap();

    assert!(matches!(read, Err(DriveError::NotFound)), "{read:?}");
}

/// Gives the instance its machine runs as when it's dropped.
struct UsesItsMachineLast {
    control: Control,
    instance: Option<oneshot::Sender<SessionInstance>>,
}

impl Drop for UsesItsMachineLast {
    fn drop(&mut self) {
        let instance = self.control.instance();
        let _ = self.instance.take().unwrap().send(instance);
    }
}

async fn a_cancelled_background_task_has_its_machine_until_it_ends<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let instance = SessionInstance { session: 1, id: 1 };
    let machine = Machine::<D>::create(instance, specification, scratch.path())
        .await
        .unwrap();
    let (sender, used_last) = oneshot::channel();
    machine.control::<TestingCapability>().spawn(|control| {
        let held = UsesItsMachineLast {
            control,
            instance: Some(sender),
        };

        async move {
            let _held = held;
            pending().await
        }
    });

    drop(machine);
    let used_last = timeout(Duration::from_secs(5), used_last).await;

    assert_eq!(used_last, Ok(Ok(instance)));
}
