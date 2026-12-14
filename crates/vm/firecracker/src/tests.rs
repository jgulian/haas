use std::num::{NonZeroU16, NonZeroU32};

use super::{FirecrackerSpecification, FirecrackerVm, Resources};
use ::domain::Domain;
use file_store::FileStore;
use file_store::local::LocalFileStore;

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_booted_vm_says_it_runs_over_its_api() {
    let scratch = testing::scratch();
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(1024).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker(), resources);
    let vm = FirecrackerVm::create(specification, scratch.path())
        .await
        .unwrap();
    vm.boot().await.unwrap();

    let info = vm
        .state
        .lock()
        .await
        .running()
        .api
        .instance_info()
        .await
        .unwrap();
    vm.shutdown(true).await.unwrap();

    assert_eq!(info.state, "Running");
}

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_second_checkpoint_saves_the_memory_as_a_layer_on_the_first() {
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("store"));
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(1024).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker(), resources);
    let vm = FirecrackerVm::create(specification, scratch.path())
        .await
        .unwrap();
    vm.boot().await.unwrap();
    vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    vm.resume().await.unwrap();

    vm.checkpoint_and_pause("second", &file_store)
        .await
        .unwrap();
    vm.shutdown(true).await.unwrap();

    let saved = file_store.list("second").await.unwrap();
    let memory: Vec<&str> = saved
        .iter()
        .map(String::as_str)
        .filter(|key| key.starts_with("second/memory"))
        .collect();
    assert_eq!(
        memory,
        [
            "second/memory.0",
            "second/memory.0.hashes",
            "second/memory.1",
            "second/memory.1.hashes"
        ]
    );
}
