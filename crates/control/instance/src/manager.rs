use std::collections::HashMap;
use std::sync::Arc;

use coordinator::{InstanceCommand, WorkerConfig, register_worker};
use domain::Fault;
use file_store::FileStore;
use machine::SessionInstance;
use sqlx::PgPool;

use crate::running_instance::RunningInstance;

/// Registers this worker with the coordinator and spawns one task per assigned
/// instance.
pub async fn manage<F: FileStore + 'static>(
    pool: &PgPool,
    file_store: Arc<F>,
    config: WorkerConfig,
) -> Result<(), Fault> {
    let (mut commands, worker_task) = register_worker(pool, Arc::clone(&file_store), config).await;
    let mut instances: HashMap<SessionInstance, RunningInstance> = HashMap::new();

    while let Some(command) = commands.recv().await {
        match command {
            InstanceCommand::Start {
                instance,
                config,
                checkpoint_root,
                handle,
                barrier,
            } => {
                let running = RunningInstance::spawn(
                    instance,
                    config,
                    checkpoint_root,
                    handle,
                    barrier,
                    Arc::clone(&file_store),
                );
                let previous = instances.insert(instance, running);
                assert!(previous.is_none(), "Instance {instance:?} is started once");
            }
            InstanceCommand::Run { instance, .. } => {
                let running = instances
                    .get_mut(&instance)
                    .unwrap_or_else(|| panic!("Run targets started instance {instance:?}"));
                running.run(instance, command);
            }
            InstanceCommand::PauseAndSave { instance, .. } => {
                let running = instances.get_mut(&instance).unwrap_or_else(|| {
                    panic!("PauseAndSave targets started instance {instance:?}")
                });
                running.pause_and_save(command);
            }
            InstanceCommand::Stop { instance } => {
                if let Some(running) = instances.remove(&instance) {
                    running.stop().await;
                }
            }
        }
    }

    for (_, instance) in instances {
        instance.stop().await;
    }
    drop(commands);
    worker_task
        .await
        .expect("Coordinator worker task finishes cleanly");

    Ok(())
}
