use std::time::SystemTime;

use super::{
    super::{Capabilities, Domain},
    FirecrackerSpecification, FirecrackerVm,
};
use crate::testing;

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
