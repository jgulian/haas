use std::time::{Duration, UNIX_EPOCH};

use serde_json::{Value, json};

use super::{
    super::{channel::ChannelName, shell::GuestCommand},
    FirecrackerVm,
    image::Image,
};
use crate::testing;

#[tokio::test]
async fn a_booted_vm_says_it_runs_over_its_api() {
    let scratch = testing::scratch();
    let image = Image::open(&testing::alpine_firecracker());
    let vm = FirecrackerVm::boot(&image, scratch.path(), &[])
        .await
        .unwrap();

    let info = vm.api.instance_info().await.unwrap();
    vm.kill().await;

    assert_eq!(info.state, "Running");
}

#[tokio::test]
async fn a_checkpoint_pauses_the_vm_until_it_resumes() {
    let scratch = testing::scratch();
    let image = Image::open(&testing::alpine_firecracker());
    let mut vm = FirecrackerVm::boot(&image, scratch.path(), &[])
        .await
        .unwrap();

    let save = vm.checkpoint().await.unwrap();
    let paused = vm.api.instance_info().await.unwrap();
    let at = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    vm.resume(at).await.unwrap();
    let clock = vm
        .shell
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
    let image = Image::open(&testing::alpine_firecracker());
    let echo = ChannelName("echo".into());
    let mut vm = FirecrackerVm::boot(&image, scratch.path(), &[echo.clone()])
        .await
        .unwrap();

    let mut channel = vm.channel(echo);
    channel.send(&"hi");
    let files = [
        ("/tmp/channel.py", include_str!("../channel/channel.py")),
        ("/tmp/echo.py", testing::ECHO),
    ];
    for (path, contents) in files {
        let write =
            GuestCommand::new(&["sh", "-c", r#"cat > "$0""#, path]).stdin(contents.as_bytes());
        vm.shell.run_checked(&write).await.unwrap();
    }
    let start = GuestCommand::new(&["sh", "-c", "python3 /tmp/echo.py >/dev/null 2>&1 &"]);
    let started = vm.shell.run(&start).await.unwrap();
    let echoed: Value = channel.receive().await.unwrap();
    vm.kill().await;

    assert_eq!(started.exit_code, 0);
    assert_eq!(echoed, json!({"echo": "hi"}));
}
