#[cfg(test)]
mod tests;

use rmpv::Value;

use coordinator::leasing::Lease;
use file_store::local::LocalFileStore;
use tunnel::{Tunnel, TunnelState};

pub struct Controller<'lease> {
    lease: &'lease Lease,
    file_store: &'lease LocalFileStore,
}

impl<'lease> Controller<'lease> {
    pub(super) fn new(
        lease: &'lease Lease,
        file_store: &'lease LocalFileStore,
    ) -> Controller<'lease> {
        Controller { lease, file_store }
    }

    pub fn file_store(&self) -> &'lease LocalFileStore {
        self.file_store
    }

    pub async fn request_checkpoint(&self, frozen: bool) {
        self.lease.request_checkpoint(frozen).await;
    }

    pub async fn tunnel(&self, name: &str, state: Option<TunnelState<Value>>) -> Tunnel<Value> {
        self.lease
            .open_stream(name, state)
            .await
            .expect("Only two participants open a stream")
    }
}
