use file_store::FileStore;
use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
use machine::SessionInstance;
use sqlx::PgPool;

pub use crate::database::leases::{ReconfigureError, SessionError};
pub use crate::database::restore::RestoreError;
use crate::database::{self, checkpoints, leases, restore};

#[derive(Clone)]
pub struct CoordinatorClient {
    pool: PgPool,
}

impl CoordinatorClient {
    /// A client for the coordinator whose state is in `pool`. The coordinator's
    /// tables are there once this returns, which
    /// [`database::create_tables`] guarantees, so the client works before
    /// any worker has registered.
    pub async fn new(pool: PgPool) -> CoordinatorClient {
        database::create_tables(&pool).await;

        CoordinatorClient { pool }
    }

    pub async fn create_session(&self) -> u64 {
        leases::add_session(&self.pool).await as u64
    }

    pub async fn freeze_session(&self, session: u64) -> Result<(), SessionError> {
        leases::freeze_session(&self.pool, session as i64).await
    }

    pub async fn checkpoint_session(
        &self,
        session: u64,
        frozen: bool,
    ) -> Result<u64, SessionError> {
        checkpoints::request_checkpoint(&self.pool, session as i64, frozen)
            .await
            .map(|checkpoint| checkpoint as u64)
    }

    pub async fn unfreeze_session(&self, session: u64) -> Result<(), SessionError> {
        leases::unfreeze_session(&self.pool, session as i64).await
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

    /// Adds an instance running `vm` to `session`, and gives its ID, which is
    /// unique within the session ([`leases::add_instance`]). It has no
    /// capabilities beyond the ones every instance has;
    /// [`CoordinatorClient::reconfigure_instances`] gives it more.
    pub async fn add_instance(&self, session: u64, vm: VmConfig) -> Result<u64, SessionError> {
        let config = InstanceConfig {
            vm,
            capabilities: CapabilitiesConfig::default(),
        };

        leases::add_instance(&self.pool, session as i64, &config)
            .await
            .map(|instance| instance as u64)
    }

    /// Replaces the capabilities of `session`'s `instances` with what
    /// `reconfigure` makes of their current ones, under the guarantees of
    /// [`leases::reconfigure_instances`].
    pub async fn reconfigure_instances<const N: usize>(
        &self,
        session: u64,
        instances: [u64; N],
        reconfigure: impl FnOnce([CapabilitiesConfig; N]) -> [CapabilitiesConfig; N],
    ) -> Result<(), ReconfigureError> {
        let instances = instances.map(|instance| instance as i64);

        leases::reconfigure_instances(&self.pool, session as i64, instances, reconfigure).await
    }

    pub async fn delete_instance(&self, session: u64, instance: u64) -> Result<(), SessionError> {
        let instance = SessionInstance {
            session: session as i64,
            id: instance as usize,
        };

        leases::delete_instance(&self.pool, instance).await
    }
}
