use std::time::SystemTime;

use super::{FirecrackerSpecification, FirecrackerVm};
use ::domain::Domain;
use ::domain::capabilities::list::Capabilities;

domain_tests::define_domain_tests!(
    #[cfg_attr(
        not(feature = "firecracker"),
        ignore = "needs Firecracker, run with --features firecracker"
    )]
    crate::FirecrackerVm,
    crate::FirecrackerSpecification::new(testing::alpine_firecracker())
);

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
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
