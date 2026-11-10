use std::{path::Path, time::SystemTime};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::{
    Capabilities, Capability, GuestTools, SessionControl, SetupKind,
    guest_tools::tests::run_to_exit,
};
use crate::{
    domain::{
        Domain, DomainControl, DomainSpecification, DriveError, GuestFault, PROGRAMS,
        channel::{CheckpointedReceiver, CheckpointedSender, Sent},
        shell::{GuestCommand, GuestShell},
    },
    testing,
};

/// Sends the host's first message back. It then stays connected, since the host drops a message
/// whose sender closes before the host takes it.
const ECHO: &str = r#"from channel import Channel

channel = Channel.connect("echo")
channel.send({"echo": channel.receive()})
channel.receive()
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

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault> {
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"setsid python3 -B "$0/echo.py" </dev/null >"$1" 2>&1 &"#,
            PROGRAMS,
            log,
        ]);

        shell.run(&start).await?.succeeded(&start)?;

        Ok(())
    }

    fn save(&self) {}
}

async fn an_added_capability_s_program_echoes_the_host<D: Domain>(specification: D::Specification) {
    let scratch = testing::scratch();
    let mut capabilities = Capabilities::new();
    capabilities.add(Echo::default());
    let mut vm = D::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let echo = vm.get_capability::<Echo>().unwrap();
    let mut channel = echo.channel.as_ref().unwrap().lock().await;
    let (to_guest, from_guest) = &mut *channel;

    // Request: the host says hi to the echo program.
    to_guest.send(json!("hi"));

    // Response: the echo program sends it back.
    let echoed = from_guest.receive().await;

    drop(channel);
    vm.kill().await;
    assert_eq!(echoed, Some(Sent::Message(json!({"echo": "hi"}))));
}

async fn a_file_put_on_the_drive_before_boot_is_in_the_guest<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, Capabilities::new(), scratch.path())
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

async fn a_file_the_guest_writes_is_on_the_drive_after_shutdown<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, Capabilities::new(), scratch.path())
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

async fn reading_a_file_the_drive_doesnt_have_is_not_found<D: Domain>(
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

mod firecracker {
    use crate::{
        domain::{FirecrackerSpecification, FirecrackerVm},
        testing,
    };

    #[tokio::test]
    async fn an_added_capability_s_program_echoes_the_host() {
        let specification = FirecrackerSpecification::new(testing::alpine_firecracker());

        super::an_added_capability_s_program_echoes_the_host::<FirecrackerVm>(specification).await;
    }

    #[tokio::test]
    async fn a_file_put_on_the_drive_before_boot_is_in_the_guest() {
        let specification = FirecrackerSpecification::new(testing::alpine_firecracker());

        super::a_file_put_on_the_drive_before_boot_is_in_the_guest::<FirecrackerVm>(specification)
            .await;
    }

    #[tokio::test]
    async fn a_file_the_guest_writes_is_on_the_drive_after_shutdown() {
        let specification = FirecrackerSpecification::new(testing::alpine_firecracker());

        super::a_file_the_guest_writes_is_on_the_drive_after_shutdown::<FirecrackerVm>(
            specification,
        )
        .await;
    }

    #[tokio::test]
    async fn reading_a_file_the_drive_doesnt_have_is_not_found() {
        let specification = FirecrackerSpecification::new(testing::alpine_firecracker());

        super::reading_a_file_the_drive_doesnt_have_is_not_found::<FirecrackerVm>(specification)
            .await;
    }
}

mod qemu {
    use std::num::{NonZeroU16, NonZeroU32};

    use crate::{
        domain::{QemuSpecification, QemuVm, Resources},
        testing,
    };

    fn specification() -> QemuSpecification {
        let resources = Resources {
            cpus: NonZeroU16::MIN,
            memory_mib: NonZeroU32::new(256).unwrap(),
            disk_gib: NonZeroU32::MIN,
        };

        QemuSpecification::new(testing::alpine_ubuntu(), None, resources)
    }

    #[tokio::test]
    async fn a_file_put_on_the_drive_before_boot_is_in_the_guest() {
        super::a_file_put_on_the_drive_before_boot_is_in_the_guest::<QemuVm>(specification()).await;
    }

    #[tokio::test]
    async fn a_file_the_guest_writes_is_on_the_drive_after_shutdown() {
        super::a_file_the_guest_writes_is_on_the_drive_after_shutdown::<QemuVm>(specification())
            .await;
    }

    #[tokio::test]
    async fn reading_a_file_the_drive_doesnt_have_is_not_found() {
        super::reading_a_file_the_drive_doesnt_have_is_not_found::<QemuVm>(specification()).await;
    }
}
