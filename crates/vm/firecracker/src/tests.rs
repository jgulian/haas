use std::num::{NonZeroU16, NonZeroU32};
use std::time::SystemTime;

use super::{FirecrackerSpecification, FirecrackerVm, Resources};
use ::domain::Domain;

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
    };
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker(), resources);
    let vm = FirecrackerVm::create(specification, scratch.path())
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
    vm.shutdown(true).await.unwrap();

    assert_eq!(info.state, "Running");
}
