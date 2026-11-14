use std::future::pending;

use futures_util::{StreamExt, stream::FuturesUnordered};
use rmpv::Value;

use crate::{
    coordinator::leasing::{CheckpointError, EndReason, Lease},
    domain::Fault,
    storage::database::Database,
    util::{
        bridge::Bridge,
        checkpoint_queue::{self, CheckpointedReceiver, CheckpointedSender},
    },
};

pub(super) struct Controller {
    lease: Lease,
    /// This end of the channel over each tunnel `tunnel` opened.
    bridges: Vec<Bridge<Value>>,
}

impl Controller {
    pub(super) fn new(lease: Lease) -> Controller {
        Controller {
            lease,
            bridges: Vec::new(),
        }
    }

    /// [`Lease::database`] of the lease this controller holds.
    pub(super) fn database(&self) -> &Database {
        self.lease.database()
    }

    /// Waits until every instance in the session is ready. It registers in the session's taking
    /// checkpoint, if there is one, and waits for it to commit. A session starts out taking one
    /// ([`Database::add_session`]), so it commits once all of its instances have booted.
    pub(super) async fn wait_until_session_is_ready(&mut self) -> Result<(), CheckpointError> {
        let Some(checkpoint) = self.lease.taking_checkpoint().await else {
            return Ok(());
        };

        self.lease.start_checkpoint(checkpoint).finish().await?;

        Ok(())
    }

    pub(super) async fn request_checkpoint(&self, frozen: bool) -> Result<(), Fault> {
        // returns immediately but sends request in
        unimplemented!()
    }

    pub(super) async fn tunnel(
        &mut self,
        name: &str,
    ) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>) {
        let tunnel = self
            .lease
            .open_stream(name)
            .await
            .expect("Only two participants open a stream");
        let (to_other_end, outgoing) = checkpoint_queue::channel();
        let (incoming, from_other_end) = checkpoint_queue::channel();
        self.bridges.push(Bridge::new(
            outgoing,
            tunnel.to_other_end,
            tunnel.from_other_end,
            incoming,
        ));

        (to_other_end, from_other_end)
    }

    pub(super) async fn run(&mut self) {
        let mut running: FuturesUnordered<_> = self.bridges.iter_mut().map(Bridge::run).collect();
        if running.next().await.is_none() {
            pending::<()>().await;
        }
    }

    pub(super) async fn end(self, reason: EndReason) {
        self.lease.end(reason).await;
    }
}
