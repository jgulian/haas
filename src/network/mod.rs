//! Guest networking: a workspace VM reaches the network only through a relay on its own host.
//! Start at [`NetworkManager::attach`]. `relay` terminates the guest's TCP and dials out from
//! the host; `socket` carries frames between QEMU and an attachment.
mod relay;
pub(crate) mod socket;

use bytes::Bytes;
use tokio::sync::mpsc;

/// Frames buffered in each direction between a VM and its relay.
const CHANNEL_CAPACITY: usize = 64;

/// This host's network service, created once per process and passed to whatever starts VMs.
/// It scales with the workspaces on its host: each attachment gets its own relay.
#[derive(Clone)]
pub struct NetworkManager;

impl NetworkManager {
    /// Starts a relay for one QEMU process and returns the VM's end. The relay runs until
    /// the attachment is dropped, which happens when the VM's network adapter closes.
    pub fn attach(&self) -> NetworkAttachment {
        let (outbound, from_guest) = mpsc::channel(CHANNEL_CAPACITY);
        let (to_guest, inbound) = mpsc::channel(CHANNEL_CAPACITY);
        tokio::spawn(relay::run(from_guest, to_guest));

        NetworkAttachment { outbound, inbound }
    }
}

/// A VM's end of its relay. Each message is one complete Ethernet frame.
pub struct NetworkAttachment {
    pub outbound: mpsc::Sender<Bytes>,
    pub inbound: mpsc::Receiver<Bytes>,
}
