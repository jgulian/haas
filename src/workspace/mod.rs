use crate::coordinator::{
    Coordinator,
    leasing::{CheckpointError, EndReason, Lease, LeaseEvent},
    registry::WorkerKind,
};

pub(crate) async fn serve(memory_gbs: u64, cpus: u64) {
    let coordinator = Coordinator::register(WorkerKind::Workspace { memory_gbs, cpus }).await;

    loop {
        let lease = coordinator.next().await;
        tokio::spawn(serve_lease(lease));
    }
}

async fn serve_lease(mut lease: Lease) {
    loop {
        match lease.next().await {
            LeaseEvent::Checkpoint { id, .. } => match lease.register_checkpoint(id).await {
                Ok(Some(_)) => {}
                Ok(None) => {
                    lease.end(EndReason::Frozen).await;
                    return;
                }
                Err(CheckpointError::LeaseLost) => {
                    lease.end(EndReason::Lost).await;
                    return;
                }
                Err(CheckpointError::Abandoned) => {
                    unimplemented!("abandoned checkpoint: the lease has no restore event yet");
                }
            },
            LeaseEvent::DeleteSaves(_) => {
                unimplemented!("deleting saves: the workspace has no saves yet");
            }
            LeaseEvent::Lost => {
                lease.end(EndReason::Lost).await;
                return;
            }
        }
    }
}
