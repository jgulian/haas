use std::{path::PathBuf, time::SystemTime};

use sqlx::PgPool;

use super::database;
use super::harness::Harness;
use coordinator::leasing::Lease;
use domain::Fault;
use file_store::FileStore;
use harness_standard::HarnessConfiguration;
use service_standard::{Controller, Manager};
use sessions::config::InstanceConfig;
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
        let InstanceConfig::Agent(config) = lease.instance_config().await else {
            unreachable!("An agent's instance config is a harness config");
        };
        let configuration = HarnessConfiguration {
            model: config.model,
            reasoning_effort: config.reasoning_effort,
            context_window: config.context_window,
            mcp_servers: config.mcp_servers,
        };

        Harness::new(
            agent,
            lease.session(),
            self.pool.clone(),
            self.image.clone(),
            configuration,
            config.model_request_handler,
        )
    }

    async fn restore(
        &self,
        lease: &Lease,
        participant_controller: &mut Controller<'_>,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        at: SystemTime,
    ) -> Result<Harness, Fault> {
        let mut harness = self.create(lease).await;
        harness
            .restore(
                participant_controller,
                remote_checkpoint_root,
                file_store,
                at,
            )
            .await?;

        Ok(harness)
    }
}
