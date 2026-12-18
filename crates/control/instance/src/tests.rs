use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;

use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use coordinator::{
    CoordinatorClient, InstanceCommand, InstanceEvent, InstanceHandle, WorkerConfig,
    register_worker,
};
use file_store::local::LocalFileStore;
use guest_tools::GuestTools;
use machine::{
    CapabilityAddress, CapabilityMessage, SessionInstance, TestingAction, TestingCapability,
    TestingCapabilityConfig, VmStateChange,
};
use sqlx::PgPool;
use testing::TestDatabase;
use tokio::sync::oneshot;

use crate::{CapabilitiesConfig, Instance, InstanceConfig, VmConfig};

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
                    super::$test(qemu_vm_config()).await;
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
                    super::$test(firecracker_vm_config()).await;
                }
            )*
        }
    };
}

define_vm_tests!(
    an_instance_can_be_created,
    an_instance_can_boot_via_checkpoint_request,
    a_running_instance_can_be_checkpointed_and_restored,
    a_shutdown_instance_can_be_checkpointed_and_restored,
    an_instance_can_boot_and_shutdown_repeatedly,
);

fn qemu_vm_config() -> VmConfig {
    VmConfig::Qemu {
        image: testing::alpine(),
        resources: qemu::Resources {
            cpus: NonZeroU16::MIN,
            memory_mib: NonZeroU32::new(256).unwrap(),
            disk_gib: NonZeroU32::MIN,
        },
        upload: None,
    }
}

fn firecracker_vm_config() -> VmConfig {
    VmConfig::Firecracker {
        image: testing::alpine(),
        resources: firecracker::Resources {
            cpus: NonZeroU16::MIN,
            memory_mib: NonZeroU32::new(1024).unwrap(),
            disk_gib: NonZeroU32::MIN,
        },
        upload: None,
    }
}

async fn an_instance_can_be_created(vm: VmConfig) {
    let database = TestDatabase::create().await;
    let pool = PgPool::connect_with(database.connect_options.clone())
        .await
        .unwrap();
    let (certificate, key) = testing::tunnel_certificate();
    let scratch = testing::scratch();
    let file_store = Arc::new(LocalFileStore::open(scratch.path().join("file-store")));
    let (mut commands, worker_task) = register_worker(
        &pool,
        file_store,
        WorkerConfig {
            firecracker_memory_gb: 1,
            firecracker_cpus: 1,
            qemu_memory_gb: 1,
            qemu_cpus: 1,
            address: None,
            certificate,
            key: key.into(),
        },
    )
    .await;

    let client = CoordinatorClient::new(pool).await;
    let session = client.create_session().await;
    let id = client.add_instance(session, vm).await.unwrap();
    client.unfreeze_session(session).await.unwrap();

    let InstanceCommand::Start {
        instance: session_instance,
        config,
        checkpoint_root,
        ..
    } = commands.recv().await.unwrap()
    else {
        panic!("Expected Start command for newly added instance");
    };
    assert_eq!(
        session_instance,
        SessionInstance {
            session: session as i64,
            id: id as usize
        }
    );
    assert!(checkpoint_root.is_none());

    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let instance = Instance::create(session_instance, config, &file_store)
        .await
        .unwrap();
    drop(instance);

    drop(commands);
    worker_task.await.unwrap();
}

fn test_address() -> CapabilityAddress {
    CapabilityAddress {
        machine: 0,
        name: "test".to_owned(),
    }
}

fn testing_instance_config(vm: VmConfig) -> InstanceConfig {
    InstanceConfig {
        vm,
        capabilities: CapabilitiesConfig {
            testing: Some(TestingCapabilityConfig),
            ..CapabilitiesConfig::default()
        },
    }
}

#[allow(clippy::too_many_arguments)]
async fn request_checkpoint(
    instance: &mut Instance,
    handle: &InstanceHandle,
    session_instance: SessionInstance,
    to_instance: &mut CheckpointedSender<CapabilityMessage>,
    events: &mut CheckpointedReceiver<InstanceEvent>,
    state_change: VmStateChange,
    checkpoint_root: &str,
    file_store: &LocalFileStore,
) {
    to_instance.send(CapabilityMessage {
        from: test_address(),
        to: TestingCapability::address(session_instance.id),
        value: TestingAction::RequestCheckpoint {
            frozen: false,
            state_change,
        }
        .into(),
    });

    let (stop_tx, stop_rx) = oneshot::channel();
    let (run_result, event) = tokio::join!(instance.run(handle, None, stop_rx), async {
        let event = events.receive().await;
        let _ = stop_tx.send(());

        event
    });
    run_result.unwrap();

    assert_eq!(
        event,
        Some(InstanceEvent::RequestCheckpoint {
            instance: session_instance,
            fence: 0,
            frozen: false,
            fault: None,
        })
    );

    instance
        .checkpoint_and_pause(checkpoint_root, file_store)
        .await
        .unwrap();
}

async fn run_command(
    instance: &mut Instance,
    handle: &InstanceHandle,
    command: &[&str],
) -> (i32, Vec<u8>) {
    let tools = instance
        .get_capability::<GuestTools>()
        .await
        .expect("GuestTools is registered on the instance");
    let (stop_tx, stop_rx) = oneshot::channel();
    let (result, run_result) = tokio::join!(
        async {
            let result = tools.run(command, b"").await;
            let _ = stop_tx.send(());

            result
        },
        instance.run(handle, None, stop_rx),
    );
    run_result.unwrap();

    result.unwrap()
}

async fn an_instance_can_boot_via_checkpoint_request(vm: VmConfig) {
    let session_instance = SessionInstance { session: 1, id: 1 };
    let (handle, mut to_instance, mut events) = InstanceHandle::testing(session_instance);
    let config = testing_instance_config(vm);
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut instance = Instance::create(session_instance, config, &file_store)
        .await
        .unwrap();

    request_checkpoint(
        &mut instance,
        &handle,
        session_instance,
        &mut to_instance,
        &mut events,
        VmStateChange::Boot,
        "boot",
        &file_store,
    )
    .await;

    let (exit, output) = run_command(&mut instance, &handle, &["echo", "hello"]).await;

    assert_eq!((exit, output.as_slice()), (0, &b"hello\n"[..]));
}

async fn a_running_instance_can_be_checkpointed_and_restored(vm: VmConfig) {
    let session_instance = SessionInstance { session: 1, id: 1 };
    let (handle, mut to_instance, mut events) = InstanceHandle::testing(session_instance);
    let config = testing_instance_config(vm);
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut instance = Instance::create(session_instance, config.clone(), &file_store)
        .await
        .unwrap();

    request_checkpoint(
        &mut instance,
        &handle,
        session_instance,
        &mut to_instance,
        &mut events,
        VmStateChange::Boot,
        "boot",
        &file_store,
    )
    .await;

    let (exit, _) = run_command(
        &mut instance,
        &handle,
        &["sh", "-c", "echo persisted > /root/note.txt"],
    )
    .await;
    assert_eq!(exit, 0);

    instance
        .checkpoint_and_pause("running", &file_store)
        .await
        .unwrap();
    drop(instance);

    let (handle, _to_instance, _events) = InstanceHandle::testing(session_instance);
    let mut restored = Instance::restore(session_instance, config, "running", &file_store)
        .await
        .unwrap();
    let (exit, output) = run_command(&mut restored, &handle, &["cat", "/root/note.txt"]).await;

    assert_eq!((exit, output.as_slice()), (0, &b"persisted\n"[..]));
}

async fn a_shutdown_instance_can_be_checkpointed_and_restored(vm: VmConfig) {
    let session_instance = SessionInstance { session: 1, id: 1 };
    let config = testing_instance_config(vm);
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut instance = Instance::create(session_instance, config.clone(), &file_store)
        .await
        .unwrap();

    instance
        .checkpoint_and_pause("shutdown", &file_store)
        .await
        .unwrap();
    drop(instance);

    let (handle, mut to_instance, mut events) = InstanceHandle::testing(session_instance);
    let mut restored = Instance::restore(session_instance, config, "shutdown", &file_store)
        .await
        .unwrap();
    request_checkpoint(
        &mut restored,
        &handle,
        session_instance,
        &mut to_instance,
        &mut events,
        VmStateChange::Boot,
        "boot",
        &file_store,
    )
    .await;

    let (exit, output) = run_command(&mut restored, &handle, &["echo", "hello"]).await;

    assert_eq!((exit, output.as_slice()), (0, &b"hello\n"[..]));
}

async fn an_instance_can_boot_and_shutdown_repeatedly(vm: VmConfig) {
    let session_instance = SessionInstance { session: 1, id: 1 };
    let (handle, mut to_instance, mut events) = InstanceHandle::testing(session_instance);
    let config = testing_instance_config(vm);
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut instance = Instance::create(session_instance, config, &file_store)
        .await
        .unwrap();

    request_checkpoint(
        &mut instance,
        &handle,
        session_instance,
        &mut to_instance,
        &mut events,
        VmStateChange::Boot,
        "boot-1",
        &file_store,
    )
    .await;
    let (exit, _) = run_command(
        &mut instance,
        &handle,
        &["sh", "-c", "echo first > /root/cycle.txt"],
    )
    .await;
    assert_eq!(exit, 0);

    request_checkpoint(
        &mut instance,
        &handle,
        session_instance,
        &mut to_instance,
        &mut events,
        VmStateChange::Shutdown,
        "shutdown-1",
        &file_store,
    )
    .await;

    request_checkpoint(
        &mut instance,
        &handle,
        session_instance,
        &mut to_instance,
        &mut events,
        VmStateChange::Boot,
        "boot-2",
        &file_store,
    )
    .await;
    let (exit, output) = run_command(&mut instance, &handle, &["cat", "/root/cycle.txt"]).await;
    assert_eq!((exit, output.as_slice()), (0, &b"first\n"[..]));

    request_checkpoint(
        &mut instance,
        &handle,
        session_instance,
        &mut to_instance,
        &mut events,
        VmStateChange::Shutdown,
        "shutdown-2",
        &file_store,
    )
    .await;
}
