//! What runs a worker's leases: the traits each kind of participant implements, the controller a
//! participant is handed, and `serve`, which runs a participant for each lease a worker takes.

mod controller;
mod participant;

use std::{sync::Arc, time::SystemTime};

use coordinator::Coordinator;
use coordinator::leasing::{Lease, LeaseEvent};
use file_store::FileStore;
use file_store::local::LocalFileStore;
use sessions::checkpoints::{CheckpointError, CheckpointEvent};
use sessions::leases::EndReason;
use sessions::workers::WorkerKind;
use sqlx::PgPool;
use tokio::sync::oneshot;

pub use controller::Controller;
pub use participant::{Manager, Participant, ParticipantCheckpoint};

/// Registers a worker of `worker_kind` and runs one of `manager`'s participants for each lease it
/// takes. It never returns.
pub async fn serve(worker_kind: WorkerKind, manager: impl Manager, pool: PgPool) {
    let coordinator = Coordinator::from_env(pool).await;
    let worker = coordinator.register(worker_kind).await;
    let file_store = Arc::new(LocalFileStore::from_env());
    let manager = Arc::new(manager);

    loop {
        tokio::spawn(serve_lease(
            manager.clone(),
            file_store.clone(),
            worker.next().await,
        ));
    }
}

async fn serve_lease<M: Manager>(manager: Arc<M>, file_store: Arc<impl FileStore>, lease: Lease) {
    let mut controller = Controller::new(&lease);
    let mut system_time = SystemTime::now();
    let started = match lease.recovery_line().await {
        Some(recovery_line) => {
            let remote_checkpoint_root = instance_checkpoint_root(
                &recovery_line.file_store_base_location,
                lease.target().instance_id(),
            );
            system_time = recovery_line.resume_at;

            manager
                .restore(
                    &lease,
                    &mut controller,
                    &remote_checkpoint_root,
                    &*file_store,
                    system_time,
                )
                .await
        }
        None => {
            let mut participant = manager.create(&lease).await;
            match participant.boot(&mut controller, system_time).await {
                Ok(()) => Ok(participant),
                Err(fault) => {
                    participant.cleanup().await;
                    Err(fault)
                }
            }
        }
    };
    let mut participant = match started {
        Ok(participant) => participant,
        Err(fault) => {
            lease
                .end(EndReason::CouldNotStart(format!("{fault:?}")))
                .await;
            return;
        }
    };
    let mut taking_checkpoint = lease.taking_checkpoint().await;
    let reason = 'serving: loop {
        let (request_checkpoint, checkpoint_requested) = oneshot::channel();
        let running = participant.run(&mut controller, checkpoint_requested, system_time);
        tokio::pin!(running);

        let checkpoint = loop {
            let lease_event = match taking_checkpoint.take() {
                Some(taking_checkpoint) => LeaseEvent::Checkpoint(taking_checkpoint),
                None => tokio::select! {
                    run_result = &mut running => match run_result {
                        Ok(_) => unreachable!("A participant runs until a checkpoint is requested"),
                        Err(fault) => break 'serving EndReason::Faulted(format!("{fault:?}")),
                    },
                    lease_event = lease.next() => lease_event,
                },
            };

            match lease_event {
                LeaseEvent::Checkpoint(CheckpointEvent::Requested {
                    checkpoint,
                    file_store_base_location,
                    ..
                }) => {
                    let remote_checkpoint_root = instance_checkpoint_root(
                        &file_store_base_location,
                        lease.target().instance_id(),
                    );
                    request_checkpoint
                        .send((remote_checkpoint_root, &*file_store))
                        .ok()
                        .expect("A participant takes a checkpoint request while it runs");

                    break checkpoint;
                }
                LeaseEvent::Checkpoint(CheckpointEvent::Committed { .. }) => {
                    panic!("A checkpoint commits after this participant registers in it");
                }
                LeaseEvent::Checkpoint(CheckpointEvent::RestoreRequested { .. }) => {
                    break 'serving EndReason::Restored;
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
                LeaseEvent::Checkpoint(CheckpointEvent::Committed { frozen: true, .. }) => {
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
                LeaseEvent::Checkpoint(CheckpointEvent::RestoreRequested { .. }) => {
                    break 'serving EndReason::Restored;
                }
                LeaseEvent::Lost => {}
            }
        };
    };

    participant.cleanup().await;
    lease.end(reason).await;
}

fn instance_checkpoint_root(file_store_base_location: &str, instance: i64) -> String {
    format!("{file_store_base_location}/{instance}")
}
