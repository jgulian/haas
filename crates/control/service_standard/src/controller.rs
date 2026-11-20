#[cfg(test)]
mod tests;

use std::future::pending;

use futures_util::{StreamExt, future::join_all, stream::FuturesUnordered};
use rmpv::Value;

use bridge::{Bridge, BridgeState};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use coordinator::leasing::Lease;
use file_store::local::LocalFileStore;

pub struct Controller<'lease> {
    lease: &'lease Lease,
    file_store: &'lease LocalFileStore,
    bridges: Vec<Bridge<Value>>,
}

impl<'lease> Controller<'lease> {
    pub(super) fn new(
        lease: &'lease Lease,
        file_store: &'lease LocalFileStore,
    ) -> Controller<'lease> {
        Controller {
            lease,
            file_store,
            bridges: Vec::new(),
        }
    }

    pub fn file_store(&self) -> &'lease LocalFileStore {
        self.file_store
    }

    pub async fn request_checkpoint(&self, frozen: bool) {
        self.lease.request_checkpoint(frozen).await;
    }

    pub async fn tunnel(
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

    pub async fn checkpoint(&mut self) -> Vec<BridgeState<Value>> {
        join_all(self.bridges.iter_mut().map(Bridge::checkpoint)).await
    }

    pub async fn run(&mut self) {
        let mut running: FuturesUnordered<_> = self.bridges.iter_mut().map(Bridge::run).collect();
        if running.next().await.is_none() {
            pending::<()>().await;
        }
    }
}
