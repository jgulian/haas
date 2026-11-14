mod capabilities;
mod domain;
mod guest_tools;
mod network_relay;

use std::num::{NonZeroU16, NonZeroU32};
use std::time::SystemTime;

use super::{FirecrackerSpecification, FirecrackerVm};
use ::domain::Domain;
use ::domain::capabilities::list::Capabilities;
use qemu::{QemuSpecification, Resources};

#[tokio::test]
async fn a_booted_vm_says_it_runs_over_its_api() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let vm = FirecrackerVm::create(specification, Capabilities::new(), scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let info = vm
        .state
        .lock()
        .await
        .running()
        .api
        .instance_info()
        .await
        .unwrap();
    vm.kill().await;

    assert_eq!(info.state, "Running");
}

fn qemu_specification() -> QemuSpecification {
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };

    QemuSpecification::new(testing::alpine_ubuntu(), None, resources)
}
