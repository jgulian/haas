use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{
    super::{
        Capabilities, Domain,
        shell::{GuestCommand, GuestShell},
    },
    FirecrackerSpecification, FirecrackerVm,
};
use crate::testing;

#[tokio::test]
async fn a_booted_vm_says_it_runs_over_its_api() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut vm = FirecrackerVm::create(specification, Capabilities::new(), scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let info = vm.state.running().api.instance_info().await.unwrap();
    vm.kill().await;

    assert_eq!(info.state, "Running");
}

#[tokio::test]
async fn a_checkpoint_pauses_the_vm_until_it_resumes() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut vm = FirecrackerVm::create(specification, Capabilities::new(), scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let save = vm.checkpoint().await.unwrap();
    let paused = vm.state.running().api.instance_info().await.unwrap();
    let at = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    vm.resume(at).await.unwrap();
    let clock = vm
        .state
        .running()
        .shell
        .lock()
        .await
        .run(&GuestCommand::new(&["date", "+%s"]))
        .await
        .unwrap();
    let running = vm.state.running().api.instance_info().await.unwrap();
    vm.kill().await;

    assert_eq!(paused.state, "Paused");
    assert_eq!(running.state, "Running");
    assert!(save.snapshot.exists(), "The snapshot is saved");
    assert!(save.memory.exists(), "The memory is saved");
    let clock: u64 = clock.output.trim().parse().unwrap();
    assert!(
        (2_000_000_000..2_000_000_005).contains(&clock),
        "The guest's clock is set: {clock}"
    );
}
