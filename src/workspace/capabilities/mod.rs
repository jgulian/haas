//! Capabilities organize the code that adds to a workspace's VM into units. Each capability owns
//! its devices, its guest programs and its saved state, and a workspace selects its capabilities
//! when it is created. Whatever no capability owns is the VM's base: the OS and workspace disks,
//! the guest agent, and the guest channels the host drives it through.
//!
//! Capabilities are correct by contract: one that gives each phase of [`Capability`] that phase's
//! guarantees keeps the workspace's guarantees true with it attached, so each phase's doc says
//! what its implementor must guarantee.
//!
//! Start at [`Capability`], the phases every capability implements, and [`Capabilities`], the
//! set a workspace selected, which the QEMU backend launches, runs before each snapshot and after
//! each resume, and closes.
//!
//! - [`network`]: the data network, through a relay on this host.
//! - [`hibernation`]: frozen filesystems in a hibernation, so its disks can answer requests.
//! - [`codex_exec_server`]: a Codex exec-server in the guest, answering Codex's operations.
//!
//! To keep each one a unit of code, a capability is a child module that imports this one and the
//! QEMU backend's guest channels, and never another capability.
//!
//! # Glossary
//!
//! Each part of a [`Capability`] lives as long as one of these:
//!
//! - **Service life:** one workspace service process, from startup until it stops. A
//!   capability's `Provider` lives this long, and [`CapabilityProvider`] holds every one.
//! - **Lease:** one workspace service holding a workspace, from taking it until it releases it
//!   or the lease expires. A capability's `Handle` lives this long, and [`CapabilityHandles`]
//!   holds every one.
//! - **Process:** one QEMU process, from its launch, a spawn or a restore, until it's killed. A
//!   lease runs one or more. A capability's `Live` lives this long, and [`Lives`] holds every
//!   selected one.
//! - **Save:** what a snapshot captures, which never changes once it's returned. A capability's
//!   `State` is kept in it, so it outlives processes and leases, and [`CapabilityStates`] holds
//!   every one.
//!
//! [`lifetimes.mmd`](diagram:src/workspace/capabilities/diagrams/lifetimes.mmd)
pub(crate) mod codex_exec_server;
pub(crate) mod hibernation;
pub(crate) mod network;
#[cfg(test)]
mod tests;

use std::mem;

use anyhow::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::process::Command;
use tracing::instrument;

use crate::{
    database::WorkspaceLease,
    workspace::{
        channel::Connection,
        qemu::{Guest, Qga, SnapshotPurpose},
    },
};

pub use codex_exec_server::CodexExecServer;
pub(crate) use codex_exec_server::CodexExecServerHandle;
pub use hibernation::Hibernation;
pub use network::{Network, NetworkManager, NetworkPolicy};

use codex_exec_server::CodexExecServerState;
use hibernation::HibernationState;
use network::{NetworkHandle, NetworkState};

/// How a VM's guest came to be runnable, which a capability's `after_resume` is told.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ResumeFrom {
    /// A fresh build: the guest first answers after booting.
    #[default]
    Boot,
    /// A checkpoint: the same QEMU process continues once its snapshot is taken.
    Checkpoint,
    /// A restore: a new QEMU process loaded a save, whichever kind it was, and started its CPUs.
    /// Each capability gets back the state its `before_snapshot` kept for that save.
    Restore,
}

/// One unit added to a VM's base. An implementor is the workspace's selection as a value,
/// such as [`Network`]: fixed when the workspace is created, stored on its row and saved in every
/// manifest, since a restore must start the same devices.
trait Capability {
    /// Where the capability runs among the others: before a snapshot, lower priorities run
    /// first; after a resume, they run last, so each capability undoes its work in the reverse
    /// of the order it was done.
    const PRIORITY: i32;

    /// What provides the capability on this host, created once at startup and passed to every
    /// phase that needs it.
    type Provider;

    /// What lives exactly as long as one QEMU process, including anything taken from the
    /// provider, which dropping it gives back. Never saved: a restore on another host starts its
    /// own.
    type Live;

    /// What the workspace's claim keeps for the capability across every QEMU process it
    /// starts, so the host can reach what each process's launch starts without going through
    /// that process.
    type Handle;

    /// What the capability keeps in a save beyond its selection: returned by `before_snapshot`,
    /// stored in the save's manifest, and given back to `after_resume` by a restore from it.
    /// Every other resume gets the default.
    type State: Default + Serialize + DeserializeOwned;

    /// Adds this capability's devices to the QEMU command line, starting whatever they need on
    /// the host, and declares the guest channels it needs on `channels`, the new process's, so
    /// they are declared before its guest runs. A device whose state must not be in a save gets
    /// only an empty slot here and is attached by `after_resume`.
    ///
    /// Launching a VM's capabilities, each time QEMU starts:
    ///
    /// [`launch.mmd`](diagram:src/workspace/capabilities/diagrams/launch.mmd)
    ///
    /// # Errors
    /// - The provider can't start what the devices need, such as a relay adapter's socket pair.
    fn launch(
        &self,
        provider: &Self::Provider,
        handle: &Self::Handle,
        command: &mut Command,
        channels: &Connection,
    ) -> Result<Self::Live>;

    /// Runs each time the guest becomes runnable, as `from` says: once it first answers after a
    /// build, before the setup script; as soon as a restore has loaded the save's memory, before
    /// the clock is set or the guest answers, passing `state`, what `before_snapshot` kept for
    /// the save; and after the resume that follows a checkpoint. Every resume but a restore
    /// passes the default state.
    /// Attaches what `before_snapshot` took out, so that it is never in a memory image.
    ///
    /// Resuming a VM's capabilities, each time its guest becomes runnable:
    ///
    /// [`resume.mmd`](diagram:src/workspace/capabilities/diagrams/resume.mmd)
    ///
    /// # Errors
    /// - The guest agent or the guest fails.
    async fn after_resume(
        &self,
        provider: &Self::Provider,
        live: &mut Self::Live,
        from: ResumeFrom,
        state: Self::State,
        qga: &Qga,
        guest: &Guest,
    ) -> Result<()>;

    /// Runs before every snapshot, while the guest still runs, and removes what `after_resume`
    /// attached. Returns what the save's manifest keeps for a restore's `after_resume`.
    ///
    /// Preparing a VM's capabilities for a snapshot, before each one:
    ///
    /// [`prepare_snapshot.mmd`](diagram:src/workspace/capabilities/diagrams/prepare_snapshot.mmd)
    ///
    /// # Errors
    /// - The guest agent or the guest fails.
    async fn before_snapshot(
        &self,
        live: &mut Self::Live,
        purpose: SnapshotPurpose,
        qga: &Qga,
        guest: &Guest,
    ) -> Result<Self::State>;

    /// Ends what `launch` started, while QEMU still runs.
    ///
    /// Closing a VM's capabilities, each time QEMU stops:
    ///
    /// [`close.mmd`](diagram:src/workspace/capabilities/diagrams/close.mmd)
    ///
    /// # Errors
    /// - A task the live state owns failed.
    async fn close(live: Self::Live) -> Result<()>;
}

/// Every capability a workspace's VM is given beyond its base, fixed when the workspace
/// is created. Stored on the workspace's row and in every save's manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capabilities {
    /// Without it, the guest reaches nothing beyond its host.
    pub network: Option<Network>,
    /// Without it, a hibernation's disks may miss writes the guest still held, so a hibernated
    /// workspace's requests can't be answered from them.
    pub hibernation: Option<Hibernation>,
    /// Without it, the workspace answers every operation for Codex's exec-server with an error.
    pub codex_exec_server: Option<CodexExecServer>,
}

/// What each capability's `before_snapshot` kept for a save, one per capability; one the
/// workspace didn't select keeps the default. Stored in the save's manifest and given back to
/// each capability's `after_resume` by a restore from it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CapabilityStates {
    network: NetworkState,
    hibernation: HibernationState,
    codex_exec_server: CodexExecServerState,
}

/// What provides each capability on this host, created once at startup and passed to whatever
/// starts or saves a VM. It bundles one provider per capability, an accepted exception to passing
/// each service handle on its own, so that starting and saving a VM don't take a parameter per
/// capability.
#[derive(Clone)]
pub struct CapabilityProvider {
    pub network: NetworkManager,
}

/// The handles a workspace's claim keeps on its capabilities across every QEMU process it
/// starts, one per capability as [`CapabilityProvider`] bundles providers, and passed to
/// whatever starts a VM.
///
/// Note: this exists only to carry the network capability's relay through the generic launch
/// path. Refactoring capabilities to be cleaner is important, as is considering deleting the
/// capabilities layer altogether now that GPU capabilities are no longer a priority.
///
/// Its default is the handles of a VM started outside a lease, such as an image build's.
#[derive(Default)]
pub struct CapabilityHandles {
    network: NetworkHandle,
    /// The workspace's exec-server, which each process's launch binds.
    pub(crate) codex_exec_server: CodexExecServerHandle,
}

/// What each selected capability's launch started, beside the selection itself, for one QEMU
/// process, and how its guest first becomes runnable. Only [`Capabilities::launch`] fills one,
/// so it holds exactly the selected capabilities; a closed process keeps an empty one.
#[derive(Default)]
pub(crate) struct Lives {
    network: Option<(Network, <Network as Capability>::Live)>,
    hibernation: Option<(Hibernation, <Hibernation as Capability>::Live)>,
    codex_exec_server: Option<(CodexExecServer, <CodexExecServer as Capability>::Live)>,
    first_resume: ResumeFrom,
}

/// One kind of capability, for running the selected ones in order of [`Capability::PRIORITY`].
#[derive(Clone, Copy)]
enum Kind {
    Network,
    Hibernation,
    CodexExecServer,
}

impl Kind {
    /// Every kind of capability, lowest priority first.
    fn by_priority() -> [Self; 3] {
        let mut kinds = [
            (Network::PRIORITY, Self::Network),
            (Hibernation::PRIORITY, Self::Hibernation),
            (CodexExecServer::PRIORITY, Self::CodexExecServer),
        ];
        kinds.sort_by_key(|(priority, _)| *priority);

        kinds.map(|(_, kind)| kind)
    }
}

impl Default for Capabilities {
    /// What a workspace selects when its creator names nothing: the data network, admitting
    /// every connection, hibernation, and Codex's exec-server.
    ///
    /// Known gap: every workspace gets the Codex exec-server, which the API selects too, so its
    /// guest runs the server whether or not a Codex thread uses the workspace. Its creator can't
    /// leave it out yet.
    fn default() -> Self {
        Self {
            network: Some(Network::default()),
            hibernation: Some(Hibernation::default()),
            codex_exec_server: Some(CodexExecServer::default()),
        }
    }
}

impl CapabilityHandles {
    /// Makes the handles `lease` keeps, drawing on `capability_provider`, for the capabilities
    /// its workspace selected; one it didn't select gets the default.
    ///
    /// # Errors
    /// - A capability's provider fails to make its handle, as [`NetworkManager::hold`] says.
    pub(crate) async fn hold(
        capability_provider: &CapabilityProvider,
        lease: &WorkspaceLease,
    ) -> Result<Self> {
        let network = match &lease.workspace().device_config.capabilities.network {
            Some(_) => capability_provider.network.hold(lease).await?,
            None => NetworkHandle::default(),
        };

        Ok(Self {
            network,
            codex_exec_server: CodexExecServerHandle::default(),
        })
    }
}

impl Capabilities {
    /// Adds each selected capability's devices to `command`, starting what they need from
    /// `capability_provider` and binding it to `capability_handles`, and declares their guest
    /// channels on `channels`. `first_resume` says how the guest first becomes runnable.
    ///
    /// # Errors
    /// - A capability's provider can't start what its devices need. What earlier capabilities
    ///   started is dropped, which stops it.
    #[instrument(skip_all)]
    pub(crate) fn launch(
        &self,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
        first_resume: ResumeFrom,
        command: &mut Command,
        channels: &Connection,
    ) -> Result<Lives> {
        let network = match &self.network {
            Some(network) => Some((
                network.clone(),
                network.launch(
                    &capability_provider.network,
                    &capability_handles.network,
                    command,
                    channels,
                )?,
            )),
            None => None,
        };
        let hibernation = match &self.hibernation {
            Some(hibernation) => Some((
                hibernation.clone(),
                hibernation.launch(&(), &(), command, channels)?,
            )),
            None => None,
        };
        let codex_exec_server = match &self.codex_exec_server {
            Some(codex_exec_server) => Some((
                codex_exec_server.clone(),
                codex_exec_server.launch(
                    &(),
                    &capability_handles.codex_exec_server,
                    command,
                    channels,
                )?,
            )),
            None => None,
        };

        Ok(Lives {
            network,
            hibernation,
            codex_exec_server,
            first_resume,
        })
    }
}

impl Lives {
    /// How the guest first becomes runnable, as the launch was told.
    pub(crate) fn first_resume(&self) -> ResumeFrom {
        self.first_resume
    }

    /// Resumes each selected capability, highest priority first, as
    /// [`Capability::after_resume`] describes, giving each its part of `capability_states`.
    ///
    /// # Errors
    /// - The guest agent or the guest fails.
    #[instrument(skip_all)]
    pub(crate) async fn after_resume(
        &mut self,
        capability_provider: &CapabilityProvider,
        from: ResumeFrom,
        mut capability_states: CapabilityStates,
        qga: &Qga,
        guest: &Guest,
    ) -> Result<()> {
        for kind in Kind::by_priority().into_iter().rev() {
            match kind {
                Kind::Network => {
                    if let Some((network, live)) = &mut self.network {
                        network
                            .after_resume(
                                &capability_provider.network,
                                live,
                                from,
                                mem::take(&mut capability_states.network),
                                qga,
                                guest,
                            )
                            .await?;
                    }
                }
                Kind::Hibernation => {
                    if let Some((hibernation, live)) = &mut self.hibernation {
                        hibernation
                            .after_resume(
                                &(),
                                live,
                                from,
                                mem::take(&mut capability_states.hibernation),
                                qga,
                                guest,
                            )
                            .await?;
                    }
                }
                Kind::CodexExecServer => {
                    if let Some((codex_exec_server, live)) = &mut self.codex_exec_server {
                        codex_exec_server
                            .after_resume(
                                &(),
                                live,
                                from,
                                mem::take(&mut capability_states.codex_exec_server),
                                qga,
                                guest,
                            )
                            .await?;
                    }
                }
            }
        }

        Ok(())
    }

    /// Prepares each selected capability for a snapshot, lowest priority first, as
    /// [`Capability::before_snapshot`] describes, and returns what each kept for the save.
    ///
    /// # Errors
    /// - The guest agent or the guest fails.
    #[instrument(skip_all)]
    pub(crate) async fn before_snapshot(
        &mut self,
        purpose: SnapshotPurpose,
        qga: &Qga,
        guest: &Guest,
    ) -> Result<CapabilityStates> {
        let mut states = CapabilityStates::default();
        for kind in Kind::by_priority() {
            match kind {
                Kind::Network => {
                    if let Some((network, live)) = &mut self.network {
                        states.network = network.before_snapshot(live, purpose, qga, guest).await?;
                    }
                }
                Kind::Hibernation => {
                    if let Some((hibernation, live)) = &mut self.hibernation {
                        states.hibernation = hibernation
                            .before_snapshot(live, purpose, qga, guest)
                            .await?;
                    }
                }
                Kind::CodexExecServer => {
                    if let Some((codex_exec_server, live)) = &mut self.codex_exec_server {
                        states.codex_exec_server = codex_exec_server
                            .before_snapshot(live, purpose, qga, guest)
                            .await?;
                    }
                }
            }
        }

        Ok(states)
    }

    /// Ends what each selected capability's launch started, as [`Capability::close`] describes.
    ///
    /// # Errors
    /// - A task a capability's live state owns failed.
    #[instrument(skip_all)]
    pub(crate) async fn close(self) -> Result<()> {
        if let Some((_, live)) = self.codex_exec_server {
            CodexExecServer::close(live).await?;
        }

        if let Some((_, live)) = self.hibernation {
            Hibernation::close(live).await?;
        }

        match self.network {
            Some((_, live)) => Network::close(live).await,
            None => Ok(()),
        }
    }
}
