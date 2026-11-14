use std::time::SystemTime;

use crate::{FirecrackerSpecification, FirecrackerVm};
use domain::Domain;
use domain::capabilities::list::Capabilities;
use guest_tools::GuestTools;

#[tokio::test]
async fn guest_tools_run_a_command_and_give_its_output() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = FirecrackerVm::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let id = guest_tools.shell(&["echo", "hi"]).await.unwrap().unwrap();
    let ran = run_to_exit(guest_tools, id, b"").await;
    vm.kill().await;

    assert_eq!(ran, (b"hi\n".to_vec(), 0));
}

#[tokio::test]
async fn guest_tools_run_commands_in_parallel() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = FirecrackerVm::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let reads = ["sh", "-c", r#"read line && echo "got $line""#];
    let reader = guest_tools.shell(&reads).await.unwrap().unwrap();
    let echo = guest_tools.shell(&["echo", "hi"]).await.unwrap().unwrap();
    let echoed = run_to_exit(guest_tools, echo, b"").await;
    let read = run_to_exit(guest_tools, reader, b"there\n").await;
    vm.kill().await;

    assert_eq!(echoed, (b"hi\n".to_vec(), 0));
    assert_eq!(read, (b"got there\n".to_vec(), 0));
}

pub(super) async fn run_to_exit(guest_tools: &GuestTools, id: u64, input: &[u8]) -> (Vec<u8>, i32) {
    let mut input = input;
    let mut output = Vec::new();
    loop {
        let io = guest_tools.io(id, input).await.unwrap().unwrap();
        input = b"";
        output.extend(io.output);
        if let Some(exit) = io.exit {
            return (output, exit);
        }
    }
}
