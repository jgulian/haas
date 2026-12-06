use file_store::FileStore;
use instance_config::InstanceConfig;
use sqlx::PgPool;

use crate::database::{checkpoints, leases, restore};
pub use crate::database::restore::RestoreError;

#[derive(Clone)]
pub struct CoordinatorClient {
    pool: PgPool,
}

impl CoordinatorClient {
    pub fn new(pool: PgPool) -> CoordinatorClient {
        CoordinatorClient { pool }
    }

    pub async fn create_session(&self, frozen: bool) -> u64 {
        leases::add_session(&self.pool, frozen).await as u64
    }

    pub async fn checkpoint_session(&self, session: u64, frozen: bool) -> u64 {
        checkpoints::request_checkpoint(&self.pool, session as i64, frozen).await as u64
    }

    pub async fn unfreeze_session(&self, session: u64) {
        leases::unfreeze_session(&self.pool, session as i64).await;
    }

    pub async fn restore_session(
        &self,
        file_store: &impl FileStore,
        session: u64,
        from_session: Option<u64>,
        checkpoint: u64,
    ) -> Result<(), RestoreError> {
        restore::restore(
            &self.pool,
            file_store,
            session as i64,
            from_session.map(|session| session as i64),
            checkpoint as i64,
        )
        .await
    }

    pub async fn add_instance(&self, session: u64, config: InstanceConfig) -> u64 {
        leases::add_instance(&self.pool, session as i64, &config).await as u64
    }

    pub async fn reconfigure_instance(&self, _instance: u64, _config: InstanceConfig) {
        unimplemented!()
    }

    pub async fn delete_instance(&self, instance: u64) {
        leases::delete_instance(&self.pool, instance as i64).await;
    }
}
