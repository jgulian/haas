//! What a workspace's VM is given beyond the secure core. The core reaches nothing off its
//! host: it has the OS and workspace disks, the guest agent, and the SSH channel the host drives
//! it through. Each capability adds one way across that boundary, and a workspace selects its
//! capabilities when it is created.
//!
//! Start at [`Capability`], the phases every capability implements, and [`Capabilities`], the
//! set a workspace selected, which the QEMU backend launches, plugs, unplugs and closes.
//!
//! - [`network`]: the data network, through a relay on this host.
//!
//! Each capability is a child module that imports this one and the QEMU backend's guest
//! channels, and never another capability.
pub(crate) mod network;
#[cfg(test)]
mod tests;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tracing::instrument;

use crate::vm::qemu::{Guest, Qmp};

pub use network::{Network, NetworkManager, NetworkPolicy};
pub(crate) use network::{Relay, Routed, TunnelStream};

/// One addition to the secure core VM. An implementor is the workspace's selection as a value,
/// such as [`Network`]: fixed when the workspace is created, stored on its row and saved in every
/// manifest, since a restore must start the same devices.
trait Capability {
    /// What provides the capability on this host, created once at startup and passed to every
    /// phase that needs it.
    type Provider;

    /// What lives exactly as long as one QEMU process, including anything taken from the
    /// provider, which dropping it gives back. Never saved: a restore on another host starts its
    /// own.
    type Live;

    /// What the workspace's holder keeps for the capability across every QEMU process it
    /// starts, so the host can reach what each process's launch starts without going through
    /// that process.
    type Handle;

    /// Adds this capability's devices to the QEMU command line, starting whatever they need on
    /// the host. A device whose state must not be in a save gets only an empty slot here and is
    /// attached by `plug`.
    ///
    /// Launching a VM's capabilities, each time QEMU starts:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Launching a VM's capabilities
    ///     %% profile: vm-create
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

    /// Runs each time the guest becomes runnable: once it first answers after a build, before
    /// the setup script, or after a restore; and after the resume that follows a save. Attaches
    /// what `unplug` took out, so that it is never in a memory image.
    ///
    /// Plugging a VM's capabilities, each time its guest becomes runnable:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Plugging a VM's capabilities
    ///     %% profile: vm-save
    ///     participant WS as Workspace service
    ///     loop each time the guest becomes runnable
    ///         alt the guest first answers, after a build or a restore
    ///             %% span: qemu::wait_until_ready > capabilities::plug
    ///             WS->>WS: plug each selected capability, before the setup script or the next request [takes {{capabilities::plug}}]
    ///         else a persist resumed the guest
    ///             %% span: checkpoint::persist > capabilities::plug
    ///             WS->>WS: plug each selected capability again
    ///         else a failed hibernation resumed the guest
    ///             %% span: checkpoint::hibernate > capabilities::plug
    ///             WS->>WS: plug each selected capability again
    ///         end
    ///         opt the workspace selected network
    ///             %% span: capabilities::plug > network::plug
    ///             WS->>WS: plug the network capability [takes {{network::plug}}]
    ///         end
    ///     end
    /// ```
    ///
    /// # Errors
    /// - QMP or the guest fails.
    async fn plug(
        &self,
        provider: &Self::Provider,
        live: &mut Self::Live,
        qmp: &Qmp,
        guest: &Guest,
    ) -> Result<()>;

    /// Runs before every save, while the guest still runs, and removes what `plug` attached.
    ///
    /// Unplugging a VM's capabilities, before each save:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Unplugging a VM's capabilities
    ///     %% profile: vm-save
    ///     participant WS as Workspace service
    ///     loop each save
    ///         alt a persist, which keeps the VM running
    ///             %% span: checkpoint::persist > capabilities::unplug
    ///             WS->>WS: unplug each selected capability while the guest still runs [takes {{capabilities::unplug}}]
    ///         else a hibernation, which stops it
    ///             %% span: checkpoint::hibernate > capabilities::unplug
    ///             WS->>WS: unplug each selected capability while the guest still runs
    ///         end
    ///         opt the workspace selected network
    ///             %% span: capabilities::unplug > network::unplug
    ///             WS->>WS: unplug the network capability [takes {{network::unplug}}]
    ///         end
    ///     end
    /// ```
    ///
    /// # Errors
    /// - QMP or the guest fails. The save then plugs every capability again.
    async fn unplug(&self, live: &mut Self::Live, qmp: &Qmp, guest: &Guest) -> Result<()>;

    /// Ends what `launch` started, while QEMU still runs.
    ///
    /// Closing a VM's capabilities, each time QEMU stops:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Closing a VM's capabilities
    ///     %% profile: vm-hibernate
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

/// What provides each capability on this host, created once at startup and passed to whatever
/// starts or saves a VM. It bundles one provider per capability, an accepted exception to passing
/// each service handle on its own, so that starting and saving a VM don't take a parameter per
/// capability.
#[derive(Clone)]
pub struct CapabilityProvider {
    pub network: NetworkManager,
}

/// The handles a workspace's holder keeps on its capabilities across every QEMU process it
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
/// process. Only [`Capabilities::launch`] fills one, so it holds exactly the selected
/// capabilities; a closed process keeps an empty one.
#[derive(Default)]
pub(crate) struct Lives {
    network: Option<(Network, <Network as Capability>::Live)>,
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
    /// `capability_provider` and binding it to `capability_handles`.
    ///
    /// # Errors
    /// - A capability's provider can't start what its devices need. What earlier capabilities
    ///   started is dropped, which stops it.
    #[instrument(skip_all)]
    pub(crate) fn launch(
        &self,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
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

        Ok(Lives { network })
    }
}

impl Lives {
    /// Plugs each selected capability, as [`Capability::plug`] describes.
    ///
    /// # Errors
    /// - QMP or the guest fails.
    #[instrument(skip_all)]
    pub(crate) async fn plug(
        &mut self,
        capability_provider: &CapabilityProvider,
        qmp: &Qmp,
        guest: &Guest,
    ) -> Result<()> {
        if let Some((network, live)) = &mut self.network {
            network
                .plug(&capability_provider.network, live, qmp, guest)
                .await?;
        }

        Ok(())
    }

    /// Unplugs each selected capability, as [`Capability::unplug`] describes.
    ///
    /// # Errors
    /// - QMP or the guest fails.
    #[instrument(skip_all)]
    pub(crate) async fn unplug(&mut self, qmp: &Qmp, guest: &Guest) -> Result<()> {
        if let Some((network, live)) = &mut self.network {
            network.unplug(live, qmp, guest).await?;
        }

        Ok(())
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
