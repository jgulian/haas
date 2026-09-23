use anyhow::{Result, bail};
use async_trait::async_trait;
use haas::harness::{EventDecoder, HarnessManager, ThreadId, ThreadOptions};

pub(crate) struct UnavailableHarness;

#[async_trait]
impl HarnessManager for UnavailableHarness {
    async fn start_thread(&self, _: ThreadOptions) -> Result<ThreadId> {
        bail!("Harness unavailable")
    }

    async fn bind_session(&self, _: &str, _: &str) -> Result<()> {
        bail!("Harness unavailable")
    }

    async fn stop_thread(&self, _: &str) -> Result<()> {
        bail!("Harness unavailable")
    }

    async fn send(&self, _: &str, _: &str) -> Result<()> {
        bail!("Harness unavailable")
    }

    fn decoder(&self, _: &str) -> Box<dyn EventDecoder> {
        unreachable!("No thread can start on an unavailable harness")
    }
}
