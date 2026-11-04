use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use super::{
    super::{
        Domain,
        channel::ChannelName,
        shell::{GuestCommand, GuestShell},
    },
    FirecrackerSpecification, FirecrackerVm,
};
use crate::testing;

#[tokio::test]
async fn a_booted_vm_says_it_runs_over_its_api() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
        channels: Vec::new(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();

    let info = vm.api.instance_info().await.unwrap();
    vm.kill().await;

    assert_eq!(info.state, "Running");
}

#[tokio::test]
async fn a_checkpoint_pauses_the_vm_until_it_resumes() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
        channels: Vec::new(),
    };
    let mut vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();

    let save = vm.checkpoint().await.unwrap();
    let paused = vm.api.instance_info().await.unwrap();
    let at = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    vm.resume(at).await.unwrap();
    let clock = vm
        .shell
        .lock()
        .await
        .run(&GuestCommand::new(&["date", "+%s"]))
        .await
        .unwrap();
    let running = vm.api.instance_info().await.unwrap();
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

#[tokio::test]
async fn a_guest_program_and_the_host_send_each_other_a_message() {
    let scratch = testing::scratch();
    let echo = ChannelName("echo".into());
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
        channels: vec![echo.clone()],
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();

    let mut channel = vm.channel(echo);
    channel.send(&"hi");
    vm.shell
        .lock()
        .await
        .write("/opt/haas/echo.py", testing::ECHO.as_bytes())
        .await
        .unwrap();
    let start = GuestCommand::new(&["sh", "-c", "python3 /opt/haas/echo.py >/dev/null 2>&1 &"]);
    let started = vm.shell.lock().await.run(&start).await.unwrap();
    let echoed: Value = channel.receive().await.unwrap();
    vm.kill().await;

    assert_eq!(started.exit_code, 0);
    assert_eq!(echoed, json!({"echo": "hi"}));
}
