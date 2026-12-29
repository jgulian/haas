use std::collections::HashMap;
use std::sync::Arc;

use coordinator::{InstanceCommand, Lease, WorkerConfig, register_worker};
use domain::Fault;
use file_store::FileStore;
use sqlx::PgPool;

use crate::running_instance::RunningInstance;

/// Registers this worker with the coordinator and spawns one task per lease it
/// takes, so an instance leased again while its last run is stopping has two.
pub async fn manage<F: FileStore + 'static>(
    pool: &PgPool,
    file_store: Arc<F>,
    config: WorkerConfig,
) -> Result<(), Fault> {
    let (mut commands, worker_task) = register_worker(pool, Arc::clone(&file_store), config).await;
    let mut instances: HashMap<Lease, RunningInstance> = HashMap::new();

    while let Some(command) = commands.recv().await {
        match command {
            InstanceCommand::Start {
                lease,
                config,
                checkpoint_root,
                handle,
                barrier,
            } => {
                let running = RunningInstance::spawn(
                    lease.instance,
                    config,
                    checkpoint_root,
                    handle,
                    barrier,
                    Arc::clone(&file_store),
                );
                let previous = instances.insert(lease, running);
                assert!(previous.is_none(), "{lease:?} is started once");
            }
            InstanceCommand::Run { lease, .. } => {
                let running = instances
                    .get_mut(&lease)
                    .unwrap_or_else(|| panic!("Run targets started {lease:?}"));
                running.run(lease.instance, command);
            }
            InstanceCommand::PauseAndSave { lease, .. } => {
                let running = instances
                    .get_mut(&lease)
                    .unwrap_or_else(|| panic!("PauseAndSave targets started {lease:?}"));
                running.pause_and_save(command);
            }
            InstanceCommand::Stop { lease } => {
                if let Some(running) = instances.remove(&lease) {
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
