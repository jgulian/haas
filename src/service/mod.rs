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
    let reason = match participant.boot(SystemTime::now()).await {
        Ok(()) => match controller.wait_until_session_is_ready().await {
            Ok(()) => loop {
                let lease_event = tokio::select! {
                    run_result = participant.run(&mut controller) => match run_result {
                        Ok(()) => unimplemented!("a participant shutting down on its own"),
                        Err(fault) => break EndReason::Faulted(format!("{fault:?}")),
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
                        let remote_checkpoint_root = format!("{file_store_base_location}/{instance}");
                        let paused_at = match participant
                            .pause_and_checkpoint(
                                &mut controller,
                                &remote_checkpoint_root,
                                &*file_store,
                            )
                            .await
                        {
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
                    }
                    LeaseEvent::Checkpoint(CheckpointEvent::Committed { frozen: true, .. }) => {
                        break EndReason::Frozen;
                    }
                    LeaseEvent::Checkpoint(CheckpointEvent::Committed {
                        frozen: false,
                        resume_at,
                        ..
                    }) => {
                        if let Err(fault) = participant.resume(&mut controller, resume_at).await {
                            break EndReason::Faulted(format!("{fault:?}"));
                        }
                    }
                    LeaseEvent::Lost => {}
                }
            },
            Err(error) => EndReason::CouldNotStart(format!("{error:?}")),
        },
        Err(fault) => EndReason::CouldNotStart(format!("{fault:?}")),
    };

    participant.cleanup().await;
    lease.end(reason).await;
}
