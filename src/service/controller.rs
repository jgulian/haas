use super::tunnel::{Tunnel, TunnelTarget};
use crate::{
    coordinator::leasing::{EndReason, Lease},
    domain::Fault,
};

pub(super) struct Controller {
    lease: Lease,
}

impl Controller {
    pub(super) fn new(lease: Lease) -> Controller {
        Controller { lease }
    }

    pub(super) async fn request_checkpoint(&self, frozen: bool) -> Result<(), Fault> {
        // returns immediately but sends request in
        unimplemented!()
    }

    pub(super) async fn tunnel(&self, tunnel_target: TunnelTarget, name: &str) -> Tunnel {
        self.lease
            .open_stream(name)
            .await
            .expect("Only two participants open a stream")
    }

    pub(super) async fn end(self, reason: EndReason) {
        self.lease.end(reason).await;
    }
}
