use std::any::type_name;
use std::num::{NonZeroU16, NonZeroU32};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use rmpv::Value;
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

use crate::{
    Capability, CapabilityAddress, CapabilityMessage, Control, Machine, MessageTarget,
    SessionInstance,
};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::shell::{CommandOutput, GuestCommand};
use domain::{Domain, DomainMetadata, DomainState, DriveError, Fault, PROGRAMS};
use file_store::local::LocalFileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use qemu::{QemuSpecification, QemuVm};

const MACHINE_ID: usize = 1;
const TEST_MACHINE_ID: usize = 0;

/// Guest echo daemon that connects to the `"echo"` channel and sends each host
/// message back.
const ECHO: &str = r#"import os
from channel import Channel

loaded, loading = os.pipe()
if os.fork():
    os.close(loading)
    os._exit(0 if os.read(loaded, 1) else 1)
os.close(loaded)
os.setsid()

channel = Channel("echo")
os.write(loading, b"\n")
os.close(loading)

while True:
    channel.send({"echo": channel.receive()})
"#;

macro_rules! define_vm_tests {
    ($($test:ident),* $(,)?) => {
        mod qemu_vm {
            use super::*;
            $(
                #[tokio::test]
                #[cfg_attr(
                    not(feature = "qemu"),
                    ignore = "needs QEMU, run with --features qemu"
                )]
                async fn $test() {
                    super::$test::<QemuVm>(qemu_specification()).await;
                }
            )*
        }

        mod firecracker_vm {
            use super::*;
            $(
                #[tokio::test]
                #[cfg_attr(
                    not(feature = "firecracker"),
                    ignore = "needs Firecracker, run with --features firecracker"
                )]
                async fn $test() {
                    super::$test::<FirecrackerVm>(firecracker_specification()).await;
                }
            )*
        }
    };
}

define_vm_tests!(
    a_checkpoint_pauses_the_domain_until_it_resumes,
    a_restored_guest_finds_its_files_where_it_left_them,
    a_file_put_on_the_drive_before_boot_is_in_the_guest,
    a_file_the_guest_writes_is_on_the_drive_after_shutdown,
    reading_a_file_the_drive_doesnt_have_is_not_found,
    an_added_capability_s_program_echoes_the_host,
    a_message_sent_before_a_checkpoint_is_echoed_first_after_a_restore,
    a_resumed_guest_s_clock_reads_the_time_it_resumed_at,
);

fn qemu_specification() -> QemuSpecification {
    let resources = qemu::Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };

    QemuSpecification::new(testing::alpine_qemu(), resources)
}

fn firecracker_specification() -> FirecrackerSpecification {
    let resources = firecracker::Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(1024).unwrap(),
    };

    FirecrackerSpecification::new(testing::alpine_firecracker(), resources)
}

async fn run_shell<D: Domain>(vm: &D, argv: &[&str]) -> CommandOutput {
    let shell = vm.shell().await;
    let mut shell = shell.lock().await;

    shell.run(&GuestCommand::new(argv)).await.unwrap()
}

fn test_address() -> CapabilityAddress {
    CapabilityAddress {
        machine: TEST_MACHINE_ID,
        name: "test".to_owned(),
    }
}

fn echo_address() -> CapabilityAddress {
    CapabilityAddress {
        machine: MACHINE_ID,
        name: type_name::<Echo>().to_owned(),
    }
}

struct Echo {
    control: Control,
    sent: Arc<Notify>,
}

#[async_trait]
impl Capability for Echo {
    fn load(_state: Value, control: Control) -> Self {
        Echo {
            control,
            sent: Arc::new(Notify::new()),
        }
    }

    fn save(&self) -> Value {
        Value::Nil
    }

    fn on_prepare(&mut self) -> Result<(), Fault> {
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");
        drive
            .write(&Path::new(PROGRAMS).join("echo.py"), ECHO.as_bytes())
            .map_err(|error| match error {
                DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for echo"),
                error => panic!("Putting echo on the drive only fails on a full disk: {error:?}"),
            })?;
        drop(drive);
        self.control.open_channel("echo");

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/echo.py" </dev/null >/dev/null 2>&1"#,
            PROGRAMS,
        ]);
        shell.run(&start).await?.succeeded()?;

        Ok(())
    }

    async fn on_channel_message(&self, channel: &str, message: Value) -> Result<(), Fault> {
        assert_eq!(channel, "echo");
        self.control
            .send_message(MessageTarget::Capability(test_address()), message);

        Ok(())
    }

    async fn on_capability_message(
        &self,
        _machine: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        self.control
            .send_message(MessageTarget::Channel("echo".to_owned()), message);
        self.sent.notify_one();

        Ok(())
    }
}

struct RunningMachine {
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), Fault>>,
}

impl RunningMachine {
    fn start<D: Domain>(
        machine: &Arc<Machine<D>>,
        cap_out: CheckpointedSender<CapabilityMessage>,
        cap_in: CheckpointedReceiver<CapabilityMessage>,
    ) -> RunningMachine {
        let (stop, stop_rx) = oneshot::channel();
        let (checkpoint_tx, _checkpoint_rx) = oneshot::channel();
        let machine = machine.clone();
        let task =
            tokio::spawn(async move { machine.run(stop_rx, checkpoint_tx, cap_out, cap_in).await });

        RunningMachine { stop, task }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap().unwrap();
    }
}

async fn a_checkpoint_pauses_the_domain_until_it_resumes<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let vm = D::create(specification, scratch.path()).await.unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    let paused = vm.metadata().await.unwrap();
    vm.resume().await.unwrap();
    let wrote = run_shell(&vm, &["sh", "-c", "echo hi > /root/notes.txt && sync"]).await;
    vm.checkpoint_and_pause("next", &file_store).await.unwrap();
    vm.resume().await.unwrap();
    let running = vm.metadata().await.unwrap();
    vm.shutdown(true).await.unwrap();

    assert_eq!(
        paused,
        DomainMetadata {
            state: DomainState { paused: true }
        }
    );
    assert_eq!(
        running,
        DomainMetadata {
            state: DomainState { paused: false }
        }
    );
    assert_eq!((wrote.output.as_str(), wrote.exit_code), ("", 0));
}

async fn a_restored_guest_finds_its_files_where_it_left_them<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let vm = D::create(specification.clone(), scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    // A domain may build a save on the one before it, so the restore is from the
    // second.
    vm.checkpoint_and_pause("first", &file_store).await.unwrap();
    vm.resume().await.unwrap();
    let write = "echo disk > /root/disk.txt && sync && echo memory > /root/memory.txt";
    let wrote = run_shell(&vm, &["sh", "-c", write]).await;
    assert_eq!(wrote.exit_code, 0);
    let save = vm.checkpoint_and_pause("next", &file_store).await.unwrap();
    vm.shutdown(true).await.unwrap();

    let restored = testing::scratch();
    let (vm, _streams) = D::restore(specification, &save, "next", &file_store, restored.path())
        .await
        .unwrap();
    vm.resume().await.unwrap();
    // Dropping the clean pages reads disk.txt from the restored disk. memory.txt
    // was never written out, so only the restored RAM has it.
    let dropped = run_shell(&vm, &["sh", "-c", "echo 3 > /proc/sys/vm/drop_caches"]).await;
    assert_eq!(dropped.exit_code, 0);
    let read = run_shell(&vm, &["cat", "/root/disk.txt", "/root/memory.txt"]).await;
    vm.shutdown(true).await.unwrap();

    assert_eq!(
        (read.output.as_str(), read.exit_code),
        ("disk\nmemory\n", 0)
    );
}

async fn a_file_put_on_the_drive_before_boot_is_in_the_guest<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, scratch.path()).await.unwrap();
    vm.drive()
        .unwrap()
        .write(Path::new("/root/note.txt"), b"from the host")
        .unwrap();

    vm.boot(SystemTime::now()).await.unwrap();
    let read = run_shell(&vm, &["cat", "/root/note.txt"]).await;
    vm.shutdown(true).await.unwrap();

    assert_eq!((read.output.as_str(), read.exit_code), ("from the host", 0));
}

async fn a_file_the_guest_writes_is_on_the_drive_after_shutdown<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, scratch.path()).await.unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let wrote = run_shell(&vm, &["sh", "-c", "echo from the guest > /root/note.txt"]).await;

    vm.shutdown(false).await.unwrap();
    let read = vm
        .drive()
        .unwrap()
        .read(Path::new("/root/note.txt"))
        .unwrap();

    assert_eq!((wrote.output.as_str(), wrote.exit_code), ("", 0));
    assert_eq!(read, b"from the guest\n");
}

async fn reading_a_file_the_drive_doesnt_have_is_not_found<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let mut vm = D::create(specification, scratch.path()).await.unwrap();

    let read = vm.drive().unwrap().read(Path::new("/root/missing.txt"));
    vm.shutdown(true).await.unwrap();

    assert!(matches!(read, Err(DriveError::NotFound)), "{read:?}");
}

async fn an_added_capability_s_program_echoes_the_host<D: Domain>(specification: D::Specification) {
    let scratch = testing::scratch();
    let machine = Arc::new(
        Machine::<D>::create(
            SessionInstance {
                session: 1,
                id: MACHINE_ID,
            },
            specification,
            scratch.path(),
        )
        .await
        .unwrap(),
    );
    machine.add_capability::<Echo>(Value::Nil).await.unwrap();
    machine.boot(SystemTime::now()).await.unwrap();

    let (cap_out_tx, mut cap_out_rx) = checkpoint_queue::channel();
    let (mut cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
    let running = RunningMachine::start(&machine, cap_out_tx, cap_in_rx);

    // Request: the host says hi to the echo program.
    cap_in_tx.send(CapabilityMessage {
        from: test_address(),
        to: echo_address(),
        value: Value::from("hi"),
    });

    // Response: the echo program sends it back.
    let echoed = cap_out_rx.receive().await.map(|message| message.value);

    running.stop().await;
    machine.shutdown(true).await.unwrap();

    let echo = Value::Map(vec![(Value::from("echo"), Value::from("hi"))]);
    assert_eq!(echoed, Some(echo));
}

async fn a_message_sent_before_a_checkpoint_is_echoed_first_after_a_restore<D: Domain>(
    specification: D::Specification,
) where
    D::Specification: Clone,
{
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let machine = Arc::new(
        Machine::<D>::create(
            SessionInstance {
                session: 1,
                id: MACHINE_ID,
            },
            specification.clone(),
            scratch.path(),
        )
        .await
        .unwrap(),
    );
    machine.add_capability::<Echo>(Value::Nil).await.unwrap();
    let sent = machine.get_capability::<Echo>().await.unwrap().sent.clone();
    machine.boot(SystemTime::now()).await.unwrap();

    let (cap_out_tx, mut cap_out_rx) = checkpoint_queue::channel();
    let (mut cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
    let running = RunningMachine::start(&machine, cap_out_tx, cap_in_rx);

    // Thing: the host sends a message, and its echo hasn't been taken when the
    // machine is saved.
    cap_in_tx.send(CapabilityMessage {
        from: test_address(),
        to: echo_address(),
        value: Value::from("before"),
    });
    sent.notified().await;
    running.stop().await;
    let out_state = (cap_out_rx.checkpoint(), cap_out_rx.checkpoint());
    let save = machine
        .checkpoint_and_pause("first", &file_store)
        .await
        .unwrap();

    // Other thing: the host sends another message and takes the next echo.
    machine.resume(SystemTime::now()).await.unwrap();
    let (cap_out_tx, mut cap_out_rx) =
        checkpoint_queue::open(out_state.0.clone(), out_state.1.clone());
    let (mut cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
    let running = RunningMachine::start(&machine, cap_out_tx, cap_in_rx);
    cap_in_tx.send(CapabilityMessage {
        from: test_address(),
        to: echo_address(),
        value: Value::from("after"),
    });
    let echoed = cap_out_rx.receive().await.map(|message| message.value);
    running.stop().await;
    machine.shutdown(true).await.unwrap();

    // Other thing again: the same with the restored machine.
    let restored = testing::scratch();
    let machine = Arc::new(
        Machine::<D>::restore(
            SessionInstance {
                session: 1,
                id: MACHINE_ID,
            },
            specification,
            &save,
            "first",
            &file_store,
            restored.path(),
        )
        .await
        .unwrap(),
    );
    machine.add_capability::<Echo>(Value::Nil).await.unwrap();
    machine.resume(SystemTime::now()).await.unwrap();
    let (cap_out_tx, mut cap_out_rx) = checkpoint_queue::open(out_state.0, out_state.1);
    let (mut cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
    let running = RunningMachine::start(&machine, cap_out_tx, cap_in_rx);
    cap_in_tx.send(CapabilityMessage {
        from: test_address(),
        to: echo_address(),
        value: Value::from("after"),
    });
    let echoed_again = cap_out_rx.receive().await.map(|message| message.value);
    running.stop().await;
    machine.shutdown(true).await.unwrap();

    let echo = Value::Map(vec![(Value::from("echo"), Value::from("before"))]);
    assert_eq!(echoed, Some(echo));
    assert_eq!(echoed_again, echoed);
}

async fn a_resumed_guest_s_clock_reads_the_time_it_resumed_at<D: Domain>(
    specification: D::Specification,
) {
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let machine = Arc::new(
        Machine::<D>::create(
            SessionInstance {
                session: 1,
                id: MACHINE_ID,
            },
            specification,
            scratch.path(),
        )
        .await
        .unwrap(),
    );
    machine.add_capability::<Echo>(Value::Nil).await.unwrap();
    machine.boot(SystemTime::now()).await.unwrap();
    machine
        .checkpoint_and_pause("first", &file_store)
        .await
        .unwrap();

    let at = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    machine.resume(at).await.unwrap();
    let (cap_out_tx, mut cap_out_rx) = checkpoint_queue::channel();
    let (mut cap_in_tx, cap_in_rx) = checkpoint_queue::channel();
    let running = RunningMachine::start(&machine, cap_out_tx, cap_in_rx);
    // The guest sets its clock before it hands on a message sent after, so
    // once this one is echoed the clock is set.
    cap_in_tx.send(CapabilityMessage {
        from: test_address(),
        to: echo_address(),
        value: Value::from("hi"),
    });
    cap_out_rx.receive().await.unwrap();
    let dated = run_shell(&machine.state().lock().await.vm, &["date", "+%s"]).await;
    running.stop().await;
    machine.shutdown(true).await.unwrap();

    assert_eq!(dated.exit_code, 0);
    let clock: u64 = dated.output.trim().parse().unwrap();
    assert!(
        (2_000_000_000..2_000_000_005).contains(&clock),
        "The guest's clock is set: {clock}"
    );
}
