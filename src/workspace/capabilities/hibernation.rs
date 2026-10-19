//! The hibernation capability: a hibernation's disks hold every write the guest made and
//! nothing changes them, so a hibernated workspace's requests can be answered from its disk.
//! Start at [`Hibernation`].
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tracing::{Instrument, info_span, instrument};

use super::{Capability, ResumeFrom};
use crate::workspace::{
    channel::Connection,
    qemu::{Guest, Qga, SnapshotPurpose},
};

/// Flushes and freezes the guest's filesystems before a hibernation, and thaws them when a
/// restore resumes the guest from it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hibernation {}

/// What the hibernation capability keeps in a save: whether it froze the guest's filesystems,
/// which only a hibernation does.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HibernationState {
    frozen: bool,
}

impl Capability for Hibernation {
    /// Freezing goes after every other capability's preparation, which may still need to write
    /// in the guest, and thawing comes before any of them resumes.
    const PRIORITY: i32 = 10;

    type Provider = ();

    type Live = ();

    type Handle = ();

    type State = HibernationState;

    /// Adds no devices: the guest agent it freezes through is part of the VM's base.
    fn launch(
        &self,
        _provider: &(),
        _handle: &(),
        _command: &mut Command,
        _channels: &Connection,
    ) -> Result<()> {
        Ok(())
    }

    /// Thaws the guest's filesystems when the save it resumes from froze them, however it
    /// resumed.
    ///
    /// Resuming the hibernation capability, each time the guest becomes runnable:
    ///
    /// [`resume.mmd`](diagram:src/workspace/capabilities/hibernation/diagrams/resume.mmd)
    ///
    /// # Errors
    /// - The guest agent fails.
    #[instrument(skip_all)]
    async fn after_resume(
        &self,
        _provider: &(),
        _live: &mut (),
        _from: ResumeFrom,
        state: HibernationState,
        qga: &Qga,
        _guest: &Guest,
    ) -> Result<()> {
        if state.frozen {
            qga.thaw().instrument(info_span!("thaw")).await?;
        }

        Ok(())
    }

    /// For a hibernation, runs `sync` in the guest, so its disks hold every write, then freezes
    /// its filesystems, so nothing writes to them again before the VM stops. A checkpoint keeps
    /// the VM running, so it does neither.
    ///
    /// Preparing the hibernation capability for a snapshot, before each one:
    ///
    /// [`prepare_snapshot.mmd`](diagram:src/workspace/capabilities/hibernation/diagrams/prepare_snapshot.mmd)
    ///
    /// # Errors
    /// - The guest's `sync` fails, or the guest agent fails.
    #[instrument(skip_all)]
    async fn before_snapshot(
        &self,
        _live: &mut (),
        purpose: SnapshotPurpose,
        qga: &Qga,
        guest: &Guest,
    ) -> Result<HibernationState> {
        if purpose == SnapshotPurpose::Checkpoint {
            return Ok(HibernationState { frozen: false });
        }

        let synced = guest
            .exec_with_input("sync", &[], None)
            .instrument(info_span!("guest_sync"))
            .await?;
        ensure!(synced.success(), "guest sync failed: {}", synced.stderr);
        qga.freeze().instrument(info_span!("fsfreeze")).await?;

        Ok(HibernationState { frozen: true })
    }

    /// Ends nothing, since its launch started nothing.
    async fn close(_live: ()) -> Result<()> {
        Ok(())
    }
}
