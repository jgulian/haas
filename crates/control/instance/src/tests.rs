use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;
use std::time::Duration;

use checkpoint_queue::CheckpointedReceiver;
use coordinator::{
    CoordinatorClient, InstanceCommand, InstanceEvent, InstanceHandle, Lease, WorkerConfig,
    register_worker,
};
use file_store::local::LocalFileStore;
use machine::{
    SessionInstance, TestingAction, TestingCapability, TestingCapabilityConfig, VmStateChange,
};
use sqlx::PgPool;
use testing::TestDatabase;
use tokio::sync::oneshot;
use tokio::time::timeout;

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
    a_boot_and_a_shutdown_requested_in_one_run_are_both_made,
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
        lease,
        config,
        checkpoint_root,
        ..
    } = commands.recv().await.unwrap()
    else {
        panic!("Expected Start command for newly added instance");
    };
    assert_eq!(
        lease.instance,
        SessionInstance {
            session: session as i64,
            id: id as usize
        }
    );
    assert!(checkpoint_root.is_none());

    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let instance = Instance::create(lease.instance, config, &file_store)
        .await
        .unwrap();
    drop(instance);

    drop(commands);
    worker_task.await.unwrap();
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

/// Has `instance`'s testing capability request a checkpoint that makes
/// `state_change`, once it runs.
fn request_checkpoint(instance: &Instance, state_change: VmStateChange) {
    let control = instance.control::<TestingCapability>();
    let action = TestingAction::RequestCheckpoint {
        frozen: false,
        state_change,
    };

    control.send_message(
        TestingCapability::address(control.instance().id),
        action.into(),
    );
}

/// Runs `instance` until it asks the coordinator for a checkpoint, and takes it.
async fn run_until_checkpoint(
    instance: &mut Instance,
    handle: &mut InstanceHandle,
    events: &mut CheckpointedReceiver<InstanceEvent>,
    checkpoint_root: &str,
    file_store: &LocalFileStore,
) {
    let session_instance = instance.control::<TestingCapability>().instance();
    let (stop_tx, stop_rx) = oneshot::channel();
    let (run_result, event) = tokio::join!(instance.run(handle, None, stop_rx), async {
        let event = timeout(Duration::from_secs(10), events.receive()).await;
        let _ = stop_tx.send(());

        event.expect("The instance asks for a checkpoint")
    });
    run_result.unwrap();

    assert_eq!(
        event,
        Some(InstanceEvent::RequestCheckpoint {
            lease: Lease {
                instance: session_instance,
                fence: 0,
            },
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
    handle: &mut InstanceHandle,
    command: &[&str],
) -> (i32, String) {
    let testing = instance
        .get_capability::<TestingCapability>()
        .await
        .expect("The config enables the testing capability");
    let (stop_tx, stop_rx) = oneshot::channel();
    let (result, run_result) = tokio::join!(
        async {
            let result = testing.run_in_guest(command).await;
            let _ = stop_tx.send(());

            result
        },
        instance.run(handle, None, stop_rx),
    );
    run_result.unwrap();

    result
}

async fn an_instance_can_boot_via_checkpoint_request(vm: VmConfig) {
    let session_instance = SessionInstance { session: 1, id: 1 };
    let (mut handle, mut events) = InstanceHandle::testing(session_instance);
    let config = testing_instance_config(vm);
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut instance = Instance::create(session_instance, config, &file_store)
        .await
        .unwrap();

    request_checkpoint(&instance, VmStateChange::Boot);
    run_until_checkpoint(&mut instance, &mut handle, &mut events, "boot", &file_store).await;

    let (exit, output) = run_command(&mut instance, &mut handle, &["echo", "hello"]).await;

    assert_eq!((exit, output.as_str()), (0, "hello\n"));
}

async fn a_running_instance_can_be_checkpointed_and_restored(vm: VmConfig) {
    let session_instance = SessionInstance { session: 1, id: 1 };
    let (mut handle, mut events) = InstanceHandle::testing(session_instance);
    let config = testing_instance_config(vm);
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut instance = Instance::create(session_instance, config.clone(), &file_store)
        .await
        .unwrap();

    request_checkpoint(&instance, VmStateChange::Boot);
    run_until_checkpoint(&mut instance, &mut handle, &mut events, "boot", &file_store).await;

    let (exit, _) = run_command(
        &mut instance,
        &mut handle,
        &["sh", "-c", "echo persisted > /root/note.txt"],
    )
    .await;
    assert_eq!(exit, 0);

    instance
        .checkpoint_and_pause("running", &file_store)
        .await
        .unwrap();
    drop(instance);

    let (mut handle, _events) = InstanceHandle::testing(session_instance);
    let mut restored = Instance::restore(session_instance, config, "running", &file_store)
        .await
        .unwrap();
    let (exit, output) = run_command(&mut restored, &mut handle, &["cat", "/root/note.txt"]).await;

    assert_eq!((exit, output.as_str()), (0, "persisted\n"));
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

    let (mut handle, mut events) = InstanceHandle::testing(session_instance);
    let mut restored = Instance::restore(session_instance, config, "shutdown", &file_store)
        .await
        .unwrap();
    request_checkpoint(&restored, VmStateChange::Boot);
    run_until_checkpoint(&mut restored, &mut handle, &mut events, "boot", &file_store).await;

    let (exit, output) = run_command(&mut restored, &mut handle, &["echo", "hello"]).await;

    assert_eq!((exit, output.as_str()), (0, "hello\n"));
}

async fn an_instance_can_boot_and_shutdown_repeatedly(vm: VmConfig) {
    let session_instance = SessionInstance { session: 1, id: 1 };
    let (mut handle, mut events) = InstanceHandle::testing(session_instance);
    let config = testing_instance_config(vm);
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut instance = Instance::create(session_instance, config, &file_store)
        .await
        .unwrap();

    request_checkpoint(&instance, VmStateChange::Boot);
    run_until_checkpoint(
        &mut instance,
        &mut handle,
        &mut events,
        "boot-1",
        &file_store,
    )
    .await;
    let (exit, _) = run_command(
        &mut instance,
        &mut handle,
        &["sh", "-c", "echo first > /root/cycle.txt"],
    )
    .await;
    assert_eq!(exit, 0);

    request_checkpoint(&instance, VmStateChange::Shutdown);
    run_until_checkpoint(
        &mut instance,
        &mut handle,
        &mut events,
        "shutdown-1",
        &file_store,
    )
    .await;

    request_checkpoint(&instance, VmStateChange::Boot);
    run_until_checkpoint(
        &mut instance,
        &mut handle,
        &mut events,
        "boot-2",
        &file_store,
    )
    .await;
    let (exit, output) = run_command(&mut instance, &mut handle, &["cat", "/root/cycle.txt"]).await;
    assert_eq!((exit, output.as_str()), (0, "first\n"));

    request_checkpoint(&instance, VmStateChange::Shutdown);
    run_until_checkpoint(
        &mut instance,
        &mut handle,
        &mut events,
        "shutdown-2",
        &file_store,
    )
    .await;
}

async fn a_boot_and_a_shutdown_requested_in_one_run_are_both_made(vm: VmConfig) {
    let session_instance = SessionInstance { session: 1, id: 1 };
    let (mut handle, mut events) = InstanceHandle::testing(session_instance);
    let config = testing_instance_config(vm);
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let mut instance = Instance::create(session_instance, config, &file_store)
        .await
        .unwrap();
    let control = instance.control::<TestingCapability>();
    // A VM's drive is offline, and there to use, while it's off.
    let vm_off = || control.drive().is_some();

    control.request_checkpoint(false, VmStateChange::Boot);
    control.request_checkpoint(false, VmStateChange::Shutdown);
    run_until_checkpoint(
        &mut instance,
        &mut handle,
        &mut events,
        "first",
        &file_store,
    )
    .await;
    let off_after_the_first = vm_off();
    run_until_checkpoint(
        &mut instance,
        &mut handle,
        &mut events,
        "second",
        &file_store,
    )
    .await;
    let off_after_the_second = vm_off();

    assert_eq!((off_after_the_first, off_after_the_second), (false, true));
}
