use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::guest_tools::run_to_exit;
use domain::capabilities::list::Capabilities;
use domain::{Domain, DomainMetadata, DomainState};
use file_store::local::LocalFileStore;
use guest_tools::GuestTools;

async fn a_checkpoint_pauses_the_domain_until_it_resumes<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    let paused = vm.metadata().await.unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let write = ["sh", "-c", "echo hi > /workspace/notes.txt && sync"];
    let write = guest_tools.shell(&write).await.unwrap().unwrap();
    let wrote = run_to_exit(guest_tools, write, b"").await;
    vm.checkpoint_and_pause("next", &file_store).await.unwrap();
    let at = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    vm.resume(at).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let date = guest_tools.shell(&["date", "+%s"]).await.unwrap().unwrap();
    let (clock, dated) = run_to_exit(guest_tools, date, b"").await;
    let running = vm.metadata().await.unwrap();
    vm.kill().await;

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
    assert_eq!(wrote, (Vec::new(), 0));
    assert_eq!(dated, 0);
    let clock: u64 = String::from_utf8(clock).unwrap().trim().parse().unwrap();
    assert!(
        (2_000_000_000..2_000_000_005).contains(&clock),
        "The guest's clock is set: {clock}"
    );
}

async fn a_command_running_at_a_checkpoint_gives_its_output_after_a_restore<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = D::create(specification.clone(), capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let reads = ["sh", "-c", r#"read line && echo "got $line""#];
    let reader = guest_tools.shell(&reads).await.unwrap().unwrap();
    let save = vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    vm.kill().await;

    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = D::restore(specification, capabilities, &save, scratch.path())
        .await
        .unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let echoed = run_to_exit(guest_tools, reader, b"hi\n").await;
    let next = guest_tools.shell(&["true"]).await.unwrap().unwrap();
    vm.kill().await;

    assert_eq!(echoed, (b"got hi\n".to_vec(), 0));
    assert_eq!(next, reader + 1);
}

async fn a_restored_guest_finds_its_files_where_it_left_them<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = D::create(specification.clone(), capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    // A domain may build a save on the one before it, so the restore is from the second.
    vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let write = "echo disk > /workspace/disk.txt && sync && echo memory > /workspace/memory.txt";
    let write = guest_tools
        .shell(&["sh", "-c", write])
        .await
        .unwrap()
        .unwrap();
    run_to_exit(guest_tools, write, b"").await;
    let save = vm.checkpoint_and_pause("next", &file_store).await.unwrap();
    vm.kill().await;

    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = D::restore(specification, capabilities, &save, scratch.path())
        .await
        .unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    // Dropping the clean pages reads disk.txt from the restored disk. memory.txt was never
    // written out, so only the restored RAM has it.
    let read = "echo 3 > /proc/sys/vm/drop_caches && cat /workspace/disk.txt /workspace/memory.txt";
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let read = guest_tools
        .shell(&["sh", "-c", read])
        .await
        .unwrap()
        .unwrap();
    let read = run_to_exit(guest_tools, read, b"").await;
    vm.kill().await;

    assert_eq!(read, (b"disk\nmemory\n".to_vec(), 0));
}

mod firecracker {
    use crate::{FirecrackerSpecification, FirecrackerVm};

    fn specification() -> FirecrackerSpecification {
        FirecrackerSpecification::new(testing::alpine_firecracker())
    }

    #[tokio::test]
    async fn a_checkpoint_pauses_the_domain_until_it_resumes() {
        super::a_checkpoint_pauses_the_domain_until_it_resumes::<FirecrackerVm>(specification())
            .await;
    }

    #[tokio::test]
    #[ignore = "Firecracker restore is unimplemented for now"]
    async fn a_command_running_at_a_checkpoint_gives_its_output_after_a_restore() {
        super::a_command_running_at_a_checkpoint_gives_its_output_after_a_restore::<FirecrackerVm>(
            specification(),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "Firecracker restore is unimplemented for now"]
    async fn a_restored_guest_finds_its_files_where_it_left_them() {
        super::a_restored_guest_finds_its_files_where_it_left_them::<FirecrackerVm>(
            specification(),
        )
        .await;
    }
}

mod qemu {
    use super::super::qemu_specification;
    use qemu::QemuVm;

    #[tokio::test]
    async fn a_checkpoint_pauses_the_domain_until_it_resumes() {
        super::a_checkpoint_pauses_the_domain_until_it_resumes::<QemuVm>(qemu_specification())
            .await;
    }

    #[tokio::test]
    #[ignore = "QEMU restore is unimplemented for now"]
    async fn a_command_running_at_a_checkpoint_gives_its_output_after_a_restore() {
        super::a_command_running_at_a_checkpoint_gives_its_output_after_a_restore::<QemuVm>(
            qemu_specification(),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "QEMU restore is unimplemented for now"]
    async fn a_restored_guest_finds_its_files_where_it_left_them() {
        super::a_restored_guest_finds_its_files_where_it_left_them::<QemuVm>(qemu_specification())
            .await;
    }
}
