use std::any::type_name;
use std::sync::OnceLock;

use async_trait::async_trait;
use rmpv::Value;
use smoltcp::wire::Ipv4Cidr;

use crate::config::NetworkRelayConfig;
use crate::gateway::Gateway;
use crate::session_network::NextHop;
use domain::Fault;
use domain::shell::GuestCommand;
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

/// The guest's network card ([`domain::network`]).
const INTERFACE: &str = "eth0";

/// Forwards IPv4 packets between the guest's network card and the relays of the
/// instances whose addresses on the session's network are their destinations.
/// Between relays a packet is a msgpack binary value. An instance without an
/// address leaves the card unopened and down. It keeps no state of its own for
/// the card: packets on their way between relays are in the machine's
/// capability messages, which
/// [`machine::Machine::checkpoint_and_pause`] saves, and those at the card are
/// dropped ([`domain::network::GuestNetwork`]).
pub struct NetworkRelay {
    config: NetworkRelayConfig,
    control: Control,
    /// Where packets outside the session's network go with outbound on,
    /// started on the first.
    gateway: OnceLock<Gateway>,
}

impl NetworkRelay {
    /// The address of the relay on `machine`.
    fn address(machine: usize) -> CapabilityAddress {
        CapabilityAddress {
            machine,
            name: type_name::<NetworkRelay>().to_owned(),
        }
    }

    /// The guest command that brings the guest's card up with `address`, this
    /// instance's on the session's network, which routes the rest of the
    /// network to it. With outbound on, everything else is routed to it too,
    /// and the gateway is the guest's nameserver.
    fn configure_interface(&self, address: Ipv4Cidr) -> GuestCommand {
        let mut command =
            format!("ip link set {INTERFACE} up && ip address add {address} dev {INTERFACE}");
        if self.config.outbound() {
            command.push_str(&format!(
                " && ip route add default dev {INTERFACE} && echo 'nameserver {}' > /etc/resolv.conf",
                self.config.haas_control()
            ));
        }

        GuestCommand::new(&["sh", "-c", &command])
    }

    /// Sends `packet`, which the guest sent on its card, where
    /// [`NetworkRelayConfig::next_hop`] says: to the relay of the instance it
    /// gives, or with outbound on, outside to the gateway. A packet that goes
    /// nowhere is dropped, as a network drops what it can't deliver.
    fn forward_packet(&self, packet: Vec<u8>) {
        match self.config.next_hop(self.control.instance().id, &packet) {
            Some(NextHop::Instance(owner)) => {
                self.control.send_message(
                    MessageTarget::Capability(NetworkRelay::address(owner)),
                    Value::Binary(packet),
                );
            }
            Some(NextHop::Gateway) if self.config.outbound() => self
                .gateway
                .get_or_init(|| Gateway::start(&self.control, self.config.clone()))
                .receive(packet, &self.control),
            Some(NextHop::Gateway) | None => {}
        }
    }
}

#[async_trait]
impl Capability for NetworkRelay {
    fn load(state: Value, control: Control) -> Self {
        let config = NetworkRelayConfig::from(state);
        if let Some(network) = &config.network {
            assert!(network.is_valid(), "The session has valid IPv4 assignments");
        }

        NetworkRelay {
            config,
            control,
            gateway: OnceLock::new(),
        }
    }

    fn save(&self) -> Value {
        Value::from(self.config.clone())
    }

    /// Opens the guest's network card when the instance has an address on the
    /// session's network.
    fn on_prepare(&mut self) -> Result<(), Fault> {
        if self.config.interface(self.control.instance().id).is_some() {
            self.control.open_network();
        }

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let Some(address) = self.config.interface(self.control.instance().id) else {
            return Ok(());
        };
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        shell
            .run(&self.configure_interface(address))
            .await?
            .succeeded()?;

        Ok(())
    }

    async fn on_channel_message(&self, _channel: &str, _message: Value) -> Result<(), Fault> {
        panic!("NetworkRelay doesn't open guest channels");
    }

    async fn on_packet(&self, packet: Vec<u8>) {
        self.forward_packet(packet);
    }

    /// Sends `message`, a packet another instance's relay sent, to the guest's
    /// card.
    async fn on_capability_message(
        &self,
        _from: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        let Value::Binary(packet) = message else {
            panic!("A capability message to NetworkRelay is a packet");
        };
        self.control.send_packet(&packet);

        Ok(())
    }
}
