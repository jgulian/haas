#[cfg(test)]
mod tests;

mod participant;
mod controller;
mod harness;
pub(crate) mod tunnel;
mod workspace;

use crate::coordinator::{
    Coordinator,
    checkpoint::CheckpointId,
    leasing::{EndReason, Lease, LeaseEvent},
    registry::WorkerKind,
};

pub(crate) async fn serve(worker_kind: WorkerKind) {
    let coordinator = Coordinator::from_env().await;
    let worker = coordinator
        .register(worker_kind)
        .await;

    loop {
        let lease = worker.next().await;
        tokio::spawn(serve_lease(lease));
    }
}

async fn serve_lease(mut lease: Lease) {
    let reason = loop {
        match lease.next().await {
            LeaseEvent::Checkpoint { id, .. } => {
                if let Some(reason) = handle_checkpoint(&mut lease, id).await {
                    break reason;
                }
            }
            LeaseEvent::DeleteSaves(_) => {
                unimplemented!("deleting saves: the workspace has no saves yet");
            }
            LeaseEvent::Lost => break EndReason::Lost,
        }
    };

    lease.end(reason).await;
}

async fn handle_checkpoint(lease: &mut Lease, id: CheckpointId) -> Option<EndReason> {
    let checkpoint = lease.start_checkpoint(id);

    unimplemented!("taking a local checkpoint: the workspace has no VM yet");

}
