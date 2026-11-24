use std::collections::HashMap;
use std::sync::Arc;

use coordinator::{InstanceCommand, WorkerConfig, register_worker};
use domain::Fault;
use file_store::FileStore;
use sqlx::PgPool;

use crate::running_instance::RunningInstance;

/// Registers this worker with the coordinator and spawns one task per assigned
/// instance.
pub async fn manage<F: FileStore + 'static>(
    pool: &PgPool,
    file_store: Arc<F>,
    config: WorkerConfig,
) -> Result<(), Fault> {
    let (mut commands, worker_task) = register_worker(pool, config).await;
    let mut instances: HashMap<usize, RunningInstance> = HashMap::new();

    while let Some(command) = commands.recv().await {
        match command {
            InstanceCommand::Start {
                instance_id,
                config,
                checkpoint_root,
                handle,
                barrier,
            } => {
                let running = RunningInstance::spawn(
                    instance_id,
                    config,
                    checkpoint_root,
                    handle,
                    barrier,
                    Arc::clone(&file_store),
                );
                let previous = instances.insert(instance_id, running);
                assert!(previous.is_none(), "Instance {instance_id} is started once");
            }
            InstanceCommand::Run { instance_id, .. } => {
                let instance = instances
                    .get_mut(&instance_id)
                    .unwrap_or_else(|| panic!("Run targets started instance {instance_id}"));
                instance.run(instance_id, command);
            }
            InstanceCommand::PauseAndSave { instance_id, .. } => {
                let instance = instances.get_mut(&instance_id).unwrap_or_else(|| {
                    panic!("PauseAndSave targets started instance {instance_id}")
                });
                instance.pause_and_save(command);
            }
            InstanceCommand::Stop { instance_id } => {
                if let Some(instance) = instances.remove(&instance_id) {
                    instance.stop().await;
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
