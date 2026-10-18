//! What a workspace's VM is given beyond the secure core. The core reaches nothing off its
//! host: it has the OS and workspace disks, the guest agent, and the SSH channel the host drives
//! it through. Each capability adds one way across that boundary, and a workspace selects its
//! capabilities when it is created.
//!
//! Start at [`Capability`], the phases every capability implements, and [`Capabilities`], the
//! set a workspace selected, which the QEMU backend launches, runs before each snapshot and after
//! each resume, and closes.
//!
//! - [`network`]: the data network, through a relay on this host.
//!
//! Each capability is a child module that imports this one and the QEMU backend's guest
//! channels, and never another capability.
pub(crate) mod network;
#[cfg(test)]
mod tests;

use std::mem;

use anyhow::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::process::Command;
use tracing::instrument;

use crate::vm::qemu::{Guest, Qmp, SnapshotPurpose};

pub use network::{Network, NetworkManager, NetworkPolicy};
pub(crate) use network::{Relay, Routed, TunnelStream};

use network::NetworkState;

/// How a VM's guest came to be runnable, which a capability's `after_resume` is told.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ResumeFrom {
    /// A fresh build: the guest first answers after booting.
    #[default]
    Boot,
    /// A checkpoint: the same QEMU process continues once its snapshot is taken.
    Checkpoint,
    /// A restore: a new QEMU process loaded a save, whichever kind it was, and the guest first
    /// answers. Each capability gets back the state its `before_snapshot` kept for that save.
    Restore,
}

/// One addition to the secure core VM. An implementor is the workspace's selection as a value,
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
    /// the host. A device whose state must not be in a save gets only an empty slot here and is
    /// attached by `after_resume`.
    ///
    /// Launching a VM's capabilities, each time QEMU starts:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Launching a VM's capabilities
    ///     participant WS as Workspace service
    ///     participant N as Network capability
    ///     participant Q as QEMU
    ///     loop each QEMU process the workspace service starts, for a build or a restore
    ///         %% span: machine::launch > capabilities::launch
    ///         WS->>WS: add each selected capability's devices to QEMU's command line [takes {{capabilities::launch}}]
    ///         opt the workspace selected network
    ///             %% span: capabilities::launch > network::launch
    ///             WS->>N: launch the network capability [takes {{network::launch}}]
    ///         end
    ///         %% span end: machine::launch > capabilities::launch
    ///         WS->>Q: QEMU starts on the finished command line
    ///     end
    /// ```
    ///
    /// # Errors
    /// - The provider can't start what the devices need, such as a relay adapter's socket pair.
    fn launch(
        &self,
        provider: &Self::Provider,
        handle: &Self::Handle,
        command: &mut Command,
    ) -> Result<Self::Live>;

    /// Runs each time the guest becomes runnable, as `from` says: once it first answers after a
    /// build, before the setup script, or after a restore, which passes `state`, what
    /// `before_snapshot` kept for the save; and after the resume that follows a checkpoint.
    /// Every resume but a restore passes the default state.
    /// Attaches what `before_snapshot` took out, so that it is never in a memory image.
    ///
    /// Resuming a VM's capabilities, each time its guest becomes runnable:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Resuming a VM's capabilities
    ///     participant WS as Workspace service
    ///     loop each time the guest becomes runnable
    ///         alt the guest first answers, after a build or a restore
    ///             %% span: qemu::wait_until_ready > capabilities::after_resume
    ///             WS->>WS: resume each selected capability, before the setup script or the next request [takes {{capabilities::after_resume}}]
    ///         else a checkpoint resumed the guest
    ///             %% span: checkpoint::persist > capabilities::after_resume
    ///             WS->>WS: resume each selected capability again
    ///         end
    ///         opt the workspace selected network
    ///             %% span: capabilities::after_resume > network::after_resume
    ///             WS->>WS: resume the network capability [takes {{network::after_resume}}]
    ///         end
    ///     end
    /// ```
    ///
    /// # Errors
    /// - QMP or the guest fails.
    async fn after_resume(
        &self,
        provider: &Self::Provider,
        live: &mut Self::Live,
        from: ResumeFrom,
        state: Self::State,
        qmp: &Qmp,
        guest: &Guest,
    ) -> Result<()>;

    /// Runs before every snapshot, while the guest still runs, and removes what `after_resume`
    /// attached. Returns what the save's manifest keeps for a restore's `after_resume`.
    ///
    /// Preparing a VM's capabilities, before each snapshot:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Preparing a VM's capabilities for a snapshot
    ///     participant WS as Workspace service
    ///     loop each snapshot
    ///         alt a checkpoint, which keeps the VM running
    ///             %% span: checkpoint::persist > capabilities::before_snapshot
    ///             WS->>WS: prepare each selected capability while the guest still runs, keeping its state for the manifest [takes {{capabilities::before_snapshot}}]
    ///         else a hibernation, which stops it
    ///             %% span: checkpoint::hibernate > capabilities::before_snapshot
    ///             WS->>WS: prepare each selected capability while the guest still runs, keeping its state for the manifest
    ///         end
    ///         opt the workspace selected network
    ///             %% span: capabilities::before_snapshot > network::before_snapshot
    ///             WS->>WS: prepare the network capability [takes {{network::before_snapshot}}]
    ///         end
    ///     end
    /// ```
    ///
    /// # Errors
    /// - QMP or the guest fails.
    async fn before_snapshot(
        &self,
        live: &mut Self::Live,
        purpose: SnapshotPurpose,
        qmp: &Qmp,
        guest: &Guest,
    ) -> Result<Self::State>;

    /// Ends what `launch` started, while QEMU still runs.
    ///
    /// Closing a VM's capabilities, each time QEMU stops:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Closing a VM's capabilities
    ///     participant WS as Workspace service
    ///     participant N as Network capability
    ///     participant Q as QEMU
    ///     loop each QEMU process the workspace service stops
    ///         %% span: capabilities::close
    ///         WS->>WS: end what each selected capability's launch started, while QEMU still runs [takes {{capabilities::close}}]
    ///         opt the workspace selected network
    ///             %% span: capabilities::close > network::close
    ///             WS->>N: close the network capability [takes {{network::close}}]
    ///         end
    ///         %% span end: capabilities::close
    ///         WS->>Q: kill QEMU and remove its cgroup
    ///     end
    /// ```
    ///
    /// # Errors
    /// - A task the live state owns failed.
    async fn close(live: Self::Live) -> Result<()>;
}

/// Every capability a workspace's VM is given beyond the secure core, fixed when the workspace
/// is created. Stored on the workspace's row and in every save's manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capabilities {
    /// Without it, the guest reaches nothing beyond its host.
    pub network: Option<Network>,
}

/// What each capability's `before_snapshot` kept for a save, one per capability; one the
/// workspace didn't select keeps the default. Stored in the save's manifest and given back to
/// each capability's `after_resume` by a restore from it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CapabilityStates {
    network: NetworkState,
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
#[derive(Clone, Default)]
pub struct CapabilityHandles {
    /// The workspace's relay, which each process's network launch binds.
    pub(crate) network: Relay,
}

/// What each selected capability's launch started, beside the selection itself, for one QEMU
/// process, and how its guest first becomes runnable. Only [`Capabilities::launch`] fills one,
/// so it holds exactly the selected capabilities; a closed process keeps an empty one.
#[derive(Default)]
pub(crate) struct Lives {
    network: Option<(Network, <Network as Capability>::Live)>,
    /// What the launch was given, until a restore's first `after_resume` gives it back.
    states: CapabilityStates,
    first_resume: ResumeFrom,
}

/// One kind of capability, for running the selected ones in order of [`Capability::PRIORITY`].
#[derive(Clone, Copy)]
enum Kind {
    Network,
}

impl Kind {
    /// Every kind of capability, lowest priority first.
    fn by_priority() -> [Self; 1] {
        let mut kinds = [(Network::PRIORITY, Self::Network)];
        kinds.sort_by_key(|(priority, _)| *priority);

        kinds.map(|(_, kind)| kind)
    }
}

impl Default for Capabilities {
    /// What a workspace selects when its creator names nothing: the data network, admitting
    /// every connection.
    fn default() -> Self {
        Self {
            network: Some(Network::default()),
        }
    }
}

impl Capabilities {
    /// Adds each selected capability's devices to `command`, starting what they need from
    /// `capability_provider` and binding it to `capability_handles`. A restore passes
    /// `capability_states`, what the save's capabilities kept, and `first_resume`, which hands
    /// them back to the first `after_resume`; a build passes the default states.
    ///
    /// # Errors
    /// - A capability's provider can't start what its devices need. What earlier capabilities
    ///   started is dropped, which stops it.
    #[instrument(skip_all)]
    pub(crate) fn launch(
        &self,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
        capability_states: CapabilityStates,
        first_resume: ResumeFrom,
        command: &mut Command,
    ) -> Result<Lives> {
        let network = match &self.network {
            Some(network) => Some((
                network.clone(),
                network.launch(
                    &capability_provider.network,
                    &capability_handles.network,
                    command,
                )?,
            )),
            None => None,
        };

        Ok(Lives {
            network,
            states: capability_states,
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
    /// [`Capability::after_resume`] describes. A restore's first resume gives each its state.
    ///
    /// # Errors
    /// - QMP or the guest fails.
    #[instrument(skip_all)]
    pub(crate) async fn after_resume(
        &mut self,
        capability_provider: &CapabilityProvider,
        from: ResumeFrom,
        qmp: &Qmp,
        guest: &Guest,
    ) -> Result<()> {
        let mut states = match from {
            ResumeFrom::Restore => mem::take(&mut self.states),
            ResumeFrom::Boot | ResumeFrom::Checkpoint => CapabilityStates::default(),
        };
        for kind in Kind::by_priority().into_iter().rev() {
            match kind {
                Kind::Network => {
                    if let Some((network, live)) = &mut self.network {
                        network
                            .after_resume(
                                &capability_provider.network,
                                live,
                                from,
                                mem::take(&mut states.network),
                                qmp,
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
    /// - QMP or the guest fails.
    #[instrument(skip_all)]
    pub(crate) async fn before_snapshot(
        &mut self,
        purpose: SnapshotPurpose,
        qmp: &Qmp,
        guest: &Guest,
    ) -> Result<CapabilityStates> {
        let mut states = CapabilityStates::default();
        for kind in Kind::by_priority() {
            match kind {
                Kind::Network => {
                    if let Some((network, live)) = &mut self.network {
                        states.network = network.before_snapshot(live, purpose, qmp, guest).await?;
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
        match self.network {
            Some((_, live)) => Network::close(live).await,
            None => Ok(()),
        }
    }
}
