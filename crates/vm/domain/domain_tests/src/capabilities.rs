use std::{path::Path, time::SystemTime};

use async_trait::async_trait;
use rmpv::Value;
use tokio::sync::Mutex;

use super::run_to_exit;
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::capabilities::list::Capabilities;
use domain::capabilities::{Capability, SessionControl, SetupKind};
use domain::shell::GuestShell;
use domain::{Domain, DomainControl, DomainSpecification, DriveError, Fault, PROGRAMS};
use file_store::local::LocalFileStore;
use guest_tools::GuestTools;

/// Sends each of the host's messages back.
const ECHO: &str = r#"def run(channel):
    while True:
        channel.send({"echo": channel.receive()})
"#;

#[derive(Default)]
struct Echo {
    channel: Option<Mutex<(CheckpointedSender<Value>, CheckpointedReceiver<Value>)>>,
}

#[async_trait]
impl Capability for Echo {
    type State = ();

    fn setup(
        &self,
        kind: SetupKind<'_, ()>,
        specification: &mut dyn DomainSpecification,
    ) -> Result<(), DriveError> {
        specification.add_channel("echo");
        if let SetupKind::Startup(drive) = kind {
            drive.write(&Path::new(PROGRAMS).join("echo.py"), ECHO.as_bytes())?;
        }

        Ok(())
    }

    fn attach(
        &mut self,
        _state: Option<()>,
        domain_control: Box<dyn DomainControl>,
        _session_control: Box<dyn SessionControl>,
    ) {
        self.channel = Some(Mutex::new(domain_control.connect_channel("echo")));
    }

    async fn start(&self, _shell: &mut dyn GuestShell, _log: &str) -> Result<(), Fault> {
        Ok(())
    }

    fn save(&self) {}
}

pub async fn an_added_capability_s_program_echoes_the_host<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(Echo::default());
    let vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let echo = vm.get_capability::<Echo>().unwrap();
    let mut channel = echo.channel.as_ref().unwrap().lock().await;
    let (to_guest, from_guest) = &mut *channel;

    // Request: the host says hi to the echo program.
    to_guest.send(Value::from("hi"));

    // Response: the echo program sends it back.
    let echoed = from_guest.receive().await;

    drop(channel);
    vm.kill().await;
    let echo = Value::Map(vec![(Value::from("echo"), Value::from("hi"))]);
    assert_eq!(echoed, Some(echo));
}

pub async fn a_message_sent_before_a_checkpoint_is_echoed_first_after_a_restore<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut capabilities = Capabilities::new();
    capabilities.add(Echo::default());
    let vm = D::create(specification.clone(), capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let echo = vm.get_capability::<Echo>().unwrap();
    let mut channel = echo.channel.as_ref().unwrap().lock().await;
    let (to_guest, from_guest) = &mut *channel;

    // Thing: the host sends a message, and its echo hasn't come when the domain is saved.
    to_guest.send(Value::from("before"));
    let save = vm.checkpoint_and_pause("first", &file_store).await.unwrap();

    // Other thing: the host sends another message and takes the next echo.
    vm.resume(SystemTime::now()).await.unwrap();
    to_guest.send(Value::from("after"));
    let echoed = from_guest.receive().await;
    drop(channel);
    vm.kill().await;

    // Other thing again: the same with the restored domain.
    let restored = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(Echo::default());
    let vm = D::restore(
        specification,
        capabilities,
        &save,
        "first",
        &file_store,
        restored.path(),
    )
    .await
    .unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let echo = vm.get_capability::<Echo>().unwrap();
    let mut channel = echo.channel.as_ref().unwrap().lock().await;
    let (to_guest, from_guest) = &mut *channel;
    to_guest.send(Value::from("after"));
    let echoed_again = from_guest.receive().await;
    drop(channel);
    vm.kill().await;

    let echo = Value::Map(vec![(Value::from("echo"), Value::from("before"))]);
    assert_eq!(echoed, Some(echo));
    assert_eq!(echoed_again, echoed);
}

pub async fn a_file_put_on_the_drive_before_boot_is_in_the_guest<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let mut vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.control()
        .drive()
        .unwrap()
        .write(Path::new("/root/note.txt"), b"from the host")
        .unwrap();

    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let cat = guest_tools
        .shell(&["cat", "/root/note.txt"])
        .await
        .unwrap()
        .unwrap();
    let read = run_to_exit(guest_tools, cat, b"").await;
    vm.kill().await;

    assert_eq!(read, (b"from the host".to_vec(), 0));
}

pub async fn a_file_the_guest_writes_is_on_the_drive_after_shutdown<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let mut vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let echo = guest_tools
        .shell(&["sh", "-c", "echo from the guest > /root/note.txt"])
        .await
        .unwrap()
        .unwrap();
    let wrote = run_to_exit(guest_tools, echo, b"").await;

    vm.shutdown().await.unwrap();
    let read = vm
        .control()
        .drive()
        .unwrap()
        .read(Path::new("/root/note.txt"))
        .unwrap();
    vm.kill().await;

    assert_eq!(wrote, (Vec::new(), 0));
    assert_eq!(read, b"from the guest\n");
}

pub async fn reading_a_file_the_drive_doesnt_have_is_not_found<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, Capabilities::new(), scratch.path())
        .await
        .unwrap();

    let read = vm
        .control()
        .drive()
        .unwrap()
        .read(Path::new("/root/missing.txt"));
    vm.kill().await;

    assert!(matches!(read, Err(DriveError::NotFound)), "{read:?}");
}
