use std::path::PathBuf;

use sqlx::PgPool;

use super::database;
use super::harness::Harness;
use coordinator::leasing::Lease;
use harness_standard::HarnessConfiguration;
use service_standard::Manager;
use sessions::leases::LeaseTarget;

/// What a harness worker keeps for the agents it runs.
pub struct HarnessManager {
    image: PathBuf,
    pool: PgPool,
}

impl HarnessManager {
    pub fn new(image: PathBuf, pool: PgPool) -> HarnessManager {
        HarnessManager { image, pool }
    }
}

impl Manager for HarnessManager {
    type Participant = Harness;

    async fn create(&self, lease: &Lease) -> Harness {
        let LeaseTarget::Agent(agent) = lease.target() else {
            unreachable!("A harness worker leases only agents");
        };
        database::create_tables(&self.pool).await;
        let metadata = lease.session_metadata().await;
        let configuration = HarnessConfiguration {
            model: metadata.harness_model,
            reasoning_effort: metadata.reasoning_effort,
            context_window: metadata.context_window,
            tools: metadata.tools,
        };

        Harness::new(
            agent,
            lease.session(),
            self.pool.clone(),
            self.image.clone(),
            configuration,
            metadata.model_request_handler,
        )
    }

    async fn restore(&self, _remote_checkpoint_root: &str) -> Harness {
        unimplemented!("restoring a harness")
    }
}
