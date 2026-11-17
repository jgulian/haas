use std::num::NonZeroU32;
use std::path::PathBuf;
use std::time::SystemTime;

use sqlx::PgPool;

use super::workspace::Workspace;
use coordinator::leasing::Lease;
use domain::Fault;
use file_store::FileStore;
use qemu::Resources;
use service_standard::{Controller, Manager};
use sessions::config::InstanceConfig;

const MIB_PER_GIB: NonZeroU32 = NonZeroU32::new(1024).unwrap();

/// What a workspace worker keeps for the workspaces it runs.
pub struct WorkspaceManager {
    image: PathBuf,
}

impl WorkspaceManager {
    pub fn new(image: PathBuf, _pool: PgPool) -> WorkspaceManager {
        WorkspaceManager { image }
    }
}

impl Manager for WorkspaceManager {
    type Participant = Workspace;

    async fn create(&self, lease: &Lease) -> Workspace {
        let InstanceConfig::Workspace(config) = lease.instance_config().await else {
            panic!("A workspace worker's lease is on a workspace");
        };
        let resources = Resources {
            cpus: config.cpus,
            memory_mib: NonZeroU32::from(config.memory_gbs).saturating_mul(MIB_PER_GIB),
            disk_gib: config.disk_gbs,
        };

        Workspace::new(lease.session(), self.image.clone(), resources)
    }

    async fn restore(
        &self,
        lease: &Lease,
        participant_controller: &mut Controller<'_>,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        at: SystemTime,
    ) -> Result<Workspace, Fault> {
        let mut workspace = self.create(lease).await;
        workspace
            .restore(
                participant_controller,
                remote_checkpoint_root,
                file_store,
                at,
            )
            .await?;

        Ok(workspace)
    }
}
