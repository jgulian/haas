use std::time::SystemTime;

use super::run_to_exit;
use domain::Domain;
use domain::capabilities::list::Capabilities;
use guest_tools::GuestTools;

pub async fn guest_tools_run_a_command_and_give_its_output<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let id = guest_tools.shell(&["echo", "hi"]).await.unwrap().unwrap();
    let ran = run_to_exit(guest_tools, id, b"").await;
    vm.kill().await;

    assert_eq!(ran, (b"hi\n".to_vec(), 0));
}

pub async fn guest_tools_run_commands_in_parallel<D: Domain>(specification: D::Specification) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = D::create(specification, capabilities, scratch.path())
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
