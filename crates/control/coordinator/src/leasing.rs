//! Taking, renewing and losing a worker's lease on one agent or one workspace, and which leases are
//! free to take.

use std::time::{Duration, SystemTime};

use sqlx::PgPool;
use tokio::{
    sync::{
        Mutex,
        mpsc::{Receiver, Sender},
    },
    time::{Instant, interval_at},
};

use super::checkpoint::Checkpoint;
use super::registry::WorkerHandle;
use sessions::barriers;
use sessions::checkpoints;
use sessions::checkpoints::{CheckpointError, CheckpointEvent};
use sessions::config::InstanceConfig;
use sessions::leases;
use sessions::leases::{EndReason, LEASE_DURATION, LeaseTarget};
use sessions::reads;
use sessions::reads::RecoveryLine;
use tunnel::{StreamFull, Tunnel, TunnelMessage, TunnelState};

const RENEW_EVERY: Duration = Duration::from_secs(LEASE_DURATION.as_secs() / 3);

pub enum LeaseEvent {
    /// Take a local checkpoint. Every message before this event is already in the checkpoint state.
    Checkpoint(CheckpointEvent),
    Lost,
}

pub struct Lease {
    worker: WorkerHandle,
    metadata: LeaseMetadata,
}

struct LeaseMetadata {
    session: i64,
    target: LeaseTarget,
    fence: u64,
    events: Mutex<Receiver<LeaseEvent>>,
}

impl Lease {
    pub(super) fn new(
        worker: WorkerHandle,
        session: i64,
        target: LeaseTarget,
        fence: u64,
        events: Receiver<LeaseEvent>,
    ) -> Lease {
        Lease {
            worker,
            metadata: LeaseMetadata {
                session,
                target,
                fence,
                events: Mutex::new(events),
            },
        }
    }

    pub fn target(&self) -> LeaseTarget {
        self.metadata.target
    }

    /// The session the leased workspace or agent belongs to.
    pub fn session(&self) -> i64 {
        self.metadata.session
    }

    pub async fn instance_config(&self) -> InstanceConfig {
        reads::instance_config(&self.worker.pool, self.metadata.target.instance_id()).await
    }

    pub async fn next(&self) -> LeaseEvent {
        let mut events = self.metadata.events.lock().await;

        events
            .recv()
            .await
            .expect("A held lease's events never stop")
    }

    pub async fn wait_at_barrier(&self) -> Result<(), EndReason> {
        barriers::reach_barrier(&self.worker.pool, self.metadata.target.instance_id()).await;

        loop {
            match self.next().await {
                LeaseEvent::Checkpoint(CheckpointEvent::BarrierRelease { .. }) => return Ok(()),
                LeaseEvent::Checkpoint(CheckpointEvent::RestoreRequested { .. }) => {
                    return Err(EndReason::Restored);
                }
                LeaseEvent::Checkpoint(CheckpointEvent::Requested { .. }) => {
                    panic!("A checkpoint is requested while its session waits at a barrier");
                }
                LeaseEvent::Lost => {}
            }
        }
    }

    pub async fn recovery_line(&self) -> Option<RecoveryLine> {
        reads::recovery_line(&self.worker.pool, self.metadata.session).await
    }

    pub(crate) fn start_checkpoint(&mut self, id: i64) -> Checkpoint<'_> {
        Checkpoint::new(self, id)
    }

    pub async fn open_stream<M: TunnelMessage>(
        &self,
        name: &str,
        state: Option<TunnelState<M>>,
    ) -> Result<Tunnel<M>, StreamFull> {
        let name = format!("{}/{name}", self.metadata.session);
        let owner = self.metadata.target.instance_id();

        self.worker
            .tunnels
            .open_tunnel(&self.worker.pool, owner, &name, state)
            .await
    }

    pub async fn request_checkpoint(&self, frozen: bool) {
        checkpoints::request_checkpoint(&self.worker.pool, self.metadata.session, frozen).await;
    }

    pub async fn register_checkpoint(
        &self,
        id: i64,
        paused_at: SystemTime,
    ) -> Result<(), CheckpointError> {
        checkpoints::register_checkpoint(
            &self.worker.pool,
            self.metadata.target.instance_id(),
            self.metadata.fence as i64,
            id,
            paused_at,
        )
        .await
    }

    pub async fn end(self, reason: EndReason) {
        leases::end_lease(
            &self.worker.pool,
            self.metadata.target.instance_id(),
            self.metadata.fence as i64,
            &reason,
        )
        .await;
    }
}

pub(super) async fn renew(
    pool: PgPool,
    target: LeaseTarget,
    fence: i64,
    events: Sender<LeaseEvent>,
) {
    let mut renewals = interval_at(Instant::now() + RENEW_EVERY, RENEW_EVERY);
    loop {
        tokio::select! {
            _ = renewals.tick() => {
                if !leases::renew_lease(&pool, target.instance_id(), fence).await {
                    let _ = events.send(LeaseEvent::Lost).await;

                    return;
                }
            }
            () = events.closed() => return,
        }
    }
}
