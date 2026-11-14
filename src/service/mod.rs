#[cfg(test)]
mod tests;

mod participant;
mod controller;
mod harness;
pub(crate) mod tunnel;
mod workspace;

use std::{sync::Arc, time::SystemTime};

use crate::coordinator::{
    Coordinator,
    leasing::{EndReason, Lease},
    registry::WorkerKind,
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

    match worker_kind {
        WorkerKind::Workspace { .. } => {
            let manager = Arc::new(WorkspaceManager::from_env());
            loop {
                tokio::spawn(serve_lease(manager.clone(), worker.next().await));
            }
        }
        WorkerKind::Harness { .. } => {
            let manager = Arc::new(HarnessManager::from_env());
            loop {
                tokio::spawn(serve_lease(manager.clone(), worker.next().await));
            }
        }
    }
}

async fn serve_lease<M: Manager>(manager: Arc<M>, lease: Lease) {
    let mut participant = manager.create(&lease).await;
    let mut controller = Controller::new(lease);
    let reason = match participant.boot(SystemTime::now()).await {
        Ok(()) => match controller.wait_until_session_is_ready().await {
            Ok(()) => match participant.run(&mut controller).await {
                Ok(()) => unimplemented!("a participant shutting down on its own"),
                Err(fault) => EndReason::Faulted(format!("{fault:?}")),
            },
            Err(error) => EndReason::CouldNotStart(format!("{error:?}")),
        },
        Err(fault) => EndReason::CouldNotStart(format!("{fault:?}")),
    };

    participant.cleanup().await;
    controller.end(reason).await;
}
