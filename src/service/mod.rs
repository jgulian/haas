#[cfg(test)]
mod tests;

mod participant;
mod controller;
mod harness;
pub(crate) mod tunnel;
mod workspace;

use std::{sync::Arc, time::SystemTime};

use crate::{
    coordinator::{
        Coordinator,
        leasing::{CheckpointError, EndReason, Lease, LeaseEvent},
        registry::WorkerKind,
    },
    storage::{
        database::checkpoints::CheckpointEvent,
        file_store::{FileStore, local::LocalFileStore},
    },
};
use tokio::sync::oneshot;

use controller::Controller;
use harness::HarnessManager;
use participant::{Manager, Participant};
use workspace::WorkspaceManager;

pub(crate) async fn serve(worker_kind: WorkerKind) {
    let coordinator = Coordinator::from_env().await;
    let worker = coordinator
        .register(worker_kind)
        .await;
    let file_store = Arc::new(LocalFileStore::from_env());

    match worker_kind {
        WorkerKind::Workspace { .. } => {
            let manager = Arc::new(WorkspaceManager::from_env());
            loop {
                tokio::spawn(serve_lease(
                    manager.clone(),
                    file_store.clone(),
                    worker.next().await,
                ));
            }
        }
        WorkerKind::Harness { .. } => {
            let manager = Arc::new(HarnessManager::from_env());
            loop {
                tokio::spawn(serve_lease(
                    manager.clone(),
                    file_store.clone(),
                    worker.next().await,
                ));
            }
        }
    }
}

async fn serve_lease<M: Manager>(manager: Arc<M>, file_store: Arc<impl FileStore>, lease: Lease) {
    let mut participant = manager.create(&lease).await;
    let mut controller = Controller::new(&lease);
    let mut system_time = SystemTime::now();
    let reason = match participant.boot(&mut controller, system_time).await {
        Ok(()) => match controller.wait_until_session_is_ready().await {
            Ok(()) => 'serving: loop {
                let (request_checkpoint, checkpoint_requested) = oneshot::channel();
                let running = participant.run(&mut controller, checkpoint_requested, system_time);
                tokio::pin!(running);

                let checkpoint = loop {
                    let lease_event = tokio::select! {
                        run_result = &mut running => match run_result {
                            Ok(_) => unreachable!("A participant runs until a checkpoint is requested"),
                            Err(fault) => break 'serving EndReason::Faulted(format!("{fault:?}")),
                        },
                        lease_event = lease.next() => lease_event,
                    };

                    match lease_event {
                        LeaseEvent::Checkpoint(CheckpointEvent::Requested {
                            checkpoint,
                            file_store_base_location,
                            ..
                        }) => {
                            let instance = lease.target().instance_id();
                            let remote_checkpoint_root =
                                format!("{file_store_base_location}/{instance}");
                            request_checkpoint
                                .send((remote_checkpoint_root, &*file_store))
                                .ok()
                                .expect("A participant takes a checkpoint request while it runs");

                            break checkpoint;
                        }
                        LeaseEvent::Checkpoint(CheckpointEvent::Committed { .. }) => {
                            panic!("A checkpoint commits after this participant registers in it");
                        }
                        LeaseEvent::Lost => {}
                    }
                };

                let paused_at = match running.await {
                    Ok(paused_at) => paused_at,
                    Err(fault) => break EndReason::Faulted(format!("{fault:?}")),
                };
                match lease.register_checkpoint(checkpoint, paused_at).await {
                    Ok(()) => {}
                    Err(CheckpointError::LeaseLost) => break EndReason::Lost,
                    Err(CheckpointError::Abandoned) => {
                        unimplemented!("a checkpoint abandoned while it's being taken")
                    }
                }

                system_time = loop {
                    match lease.next().await {
                        LeaseEvent::Checkpoint(CheckpointEvent::Committed {
                            frozen: true, ..
                        }) => {
                            break 'serving EndReason::Frozen;
                        }
                        LeaseEvent::Checkpoint(CheckpointEvent::Committed {
                            frozen: false,
                            resume_at,
                            ..
                        }) => break resume_at,
                        LeaseEvent::Checkpoint(CheckpointEvent::Requested { .. }) => {
                            panic!("A checkpoint is requested after the one being taken commits");
                        }
                        LeaseEvent::Lost => {}
                    }
                };
            },
            Err(error) => EndReason::CouldNotStart(format!("{error:?}")),
        },
        Err(fault) => EndReason::CouldNotStart(format!("{fault:?}")),
    };

    participant.cleanup().await;
    lease.end(reason).await;
}
