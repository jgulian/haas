use std::any::type_name;
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;
use std::time::SystemTime;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::messages::{GuestMessage, io_request, shell_request};
use crate::{GuestTools, GuestToolsConfig};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::{Domain, Fault};
use file_store::local::LocalFileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use machine::{CapabilityAddress, CapabilityMessage, Machine, SessionInstance};
use qemu::{QemuSpecification, QemuVm};

const MACHINE_ID: usize = 1;
const TEST_MACHINE_ID: usize = 0;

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
    guest_tools_run_a_command_and_give_its_output,
    guest_tools_run_commands_in_parallel,
    a_command_running_at_a_checkpoint_gives_its_output_after_a_restore,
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

fn test_address() -> CapabilityAddress {
    CapabilityAddress {
        machine: TEST_MACHINE_ID,
        name: "test".to_owned(),
    }
}

fn guest_tools_address() -> CapabilityAddress {
    CapabilityAddress {
        machine: MACHINE_ID,
        name: type_name::<GuestTools>().to_owned(),
    }
}

struct GuestToolsClient {
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), Fault>>,
    to_machine: CheckpointedSender<CapabilityMessage>,
    from_machine: CheckpointedReceiver<CapabilityMessage>,
}

impl GuestToolsClient {
    fn start<D: Domain>(machine: &Arc<Machine<D>>) -> GuestToolsClient {
        let (cap_out_tx, from_machine) = checkpoint_queue::channel();
        let (to_machine, cap_in_rx) = checkpoint_queue::channel();
        let (stop, stop_rx) = oneshot::channel();
        let (checkpoint_tx, _checkpoint_rx) = oneshot::channel();
        let machine = machine.clone();
        let task = tokio::spawn(async move {
            machine
                .run(stop_rx, checkpoint_tx, cap_out_tx, cap_in_rx)
                .await
        });

        GuestToolsClient {
            stop,
            task,
            to_machine,
            from_machine,
        }
    }

    async fn start_command(&mut self, id: u64, command: &[&str]) {
        self.to_machine.send(CapabilityMessage {
            from: test_address(),
            to: guest_tools_address(),
            value: shell_request(id, command),
        });
        let reply = self.next_message_for(id).await;
        assert!(matches!(reply, GuestMessage::Started { id: reply_id } if reply_id == id));
    }

    async fn run_to_exit(&mut self, id: u64, mut input: &[u8]) -> (Vec<u8>, i32) {
        let mut output = Vec::new();
        let mut completed = false;
        loop {
            self.to_machine.send(CapabilityMessage {
                from: test_address(),
                to: guest_tools_address(),
                value: io_request(id, input),
            });
            input = b"";
            let io = loop {
                match self.next_message_for(id).await {
                    GuestMessage::Io { io, .. } => break io,
                    GuestMessage::Completed { .. } => completed = true,
                    GuestMessage::Started { .. } => panic!("unexpected started reply during io"),
                    GuestMessage::Refused { why, .. } => panic!("guest_tools refused io: {why}"),
                }
            };
            output.extend(io.output);
            if let Some(exit) = io.exit {
                return (output, exit);
            }
            if !completed {
                let signal = self.next_message_for(id).await;
                assert!(matches!(signal, GuestMessage::Completed { .. }));
                completed = true;
            }
        }
    }

    async fn next_message_for(&mut self, id: u64) -> GuestMessage {
        loop {
            let message = self.from_machine.receive().await.unwrap();
            let parsed = GuestMessage::parse(&message.value).unwrap();
            let message_id = match &parsed {
                GuestMessage::Started { id }
                | GuestMessage::Io { id, .. }
                | GuestMessage::Refused { id, .. }
                | GuestMessage::Completed { id } => *id,
            };
            if message_id == id {
                return parsed;
            }
        }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap().unwrap();
    }
}

async fn guest_tools_run_a_command_and_give_its_output<D: Domain>(specification: D::Specification) {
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
    machine
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    machine.boot(SystemTime::now()).await.unwrap();

    let mut client = GuestToolsClient::start(&machine);
    client.start_command(1, &["echo", "hi"]).await;
    let ran = client.run_to_exit(1, b"").await;
    client.stop().await;
    machine.shutdown(true).await.unwrap();

    assert_eq!(ran, (b"hi\n".to_vec(), 0));
}

async fn guest_tools_run_commands_in_parallel<D: Domain>(specification: D::Specification) {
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
    machine
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    machine.boot(SystemTime::now()).await.unwrap();

    let mut client = GuestToolsClient::start(&machine);
    let reads = ["sh", "-c", r#"read line && echo "got $line""#];
    client.start_command(1, &reads).await;
    client.start_command(2, &["echo", "hi"]).await;
    let echoed = client.run_to_exit(2, b"").await;
    let read = client.run_to_exit(1, b"there\n").await;
    client.stop().await;
    machine.shutdown(true).await.unwrap();

    assert_eq!(echoed, (b"hi\n".to_vec(), 0));
    assert_eq!(read, (b"got there\n".to_vec(), 0));
}

async fn a_command_running_at_a_checkpoint_gives_its_output_after_a_restore<D: Domain>(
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
    machine
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    machine.boot(SystemTime::now()).await.unwrap();

    let mut client = GuestToolsClient::start(&machine);
    let reads = ["sh", "-c", r#"read line && echo "got $line""#];
    client.start_command(1, &reads).await;
    client.stop().await;
    let save = machine
        .checkpoint_and_pause("first", &file_store)
        .await
        .unwrap();
    machine.shutdown(true).await.unwrap();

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
    machine
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await
        .unwrap();
    machine.resume(SystemTime::now()).await.unwrap();

    let mut client = GuestToolsClient::start(&machine);
    let echoed = client.run_to_exit(1, b"hi\n").await;
    client.start_command(2, &["true"]).await;
    let (_, exit) = client.run_to_exit(2, b"").await;
    client.stop().await;
    machine.shutdown(true).await.unwrap();

    assert_eq!(echoed, (b"got hi\n".to_vec(), 0));
    assert_eq!(exit, 0);
}
