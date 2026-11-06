use crate::coordinator::{
    Coordinator,
    checkpoint::CheckpointId,
    leasing::{CheckpointError, EndReason, Lease, LeaseEvent},
    registry::WorkerKind,
};

pub(crate) async fn serve(memory_gbs: u64, cpus: u64) {
    let coordinator = Coordinator::from_env().await;
    let worker = coordinator
        .register(WorkerKind::Workspace { memory_gbs, cpus })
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

    match checkpoint.finish().await {
        Ok(Some(_)) => None,
        Ok(None) => Some(EndReason::Frozen),
        Err(CheckpointError::LeaseLost) => Some(EndReason::Lost),
        Err(CheckpointError::Abandoned) => {
            unimplemented!("abandoned checkpoint: the lease has no restore event yet");
        }
    }
}
