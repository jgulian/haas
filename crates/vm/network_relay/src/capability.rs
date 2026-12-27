use std::any::type_name;
use std::net::SocketAddrV4;

use async_trait::async_trait;
use rmpv::Value;
use smoltcp::wire::Ipv4Cidr;

use crate::config::NetworkRelayConfig;
use crate::gateway::Gateway;
use crate::guest_stream::GuestStream;
use crate::save::NetworkRelaySave;
use crate::session_network::NextHop;
use domain::Fault;
use domain::shell::GuestCommand;
use machine::{Capability, CapabilityAddress, CapabilityEvent, Control};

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
    /// Where packets to HaaS Control or outside the session's network go.
    gateway: Gateway,
}

impl NetworkRelay {
    /// The address of the relay on `machine`.
    fn address(machine: usize) -> CapabilityAddress {
        CapabilityAddress {
            machine,
            name: type_name::<NetworkRelay>().to_owned(),
        }
    }

    /// Opens a TCP connection from HaaS Control to what listens on `port` in
    /// the guest, which has an address on the session's network. Gives `None`
    /// if the guest refuses it, as it does when nothing listens there. The
    /// guest is only reached while the machine runs
    /// ([`machine::Machine::run`]), so a hook can't wait for this.
    pub async fn connect(&self, port: u16) -> Option<GuestStream> {
        let guest = self
            .config
            .interface(self.control.instance().id)
            .expect("A guest that's connected to has an address");

        self.gateway
            .connect(SocketAddrV4::new(guest.address(), port))
            .await
    }

    /// The guest command that brings the guest's card up with `address`, this
    /// instance's on the session's network, which routes the rest of the
    /// network and HaaS Control to it. With outbound on, everything else is
    /// routed to it too, and the gateway is the guest's nameserver.
    fn configure_interface(&self, address: Ipv4Cidr) -> GuestCommand {
        let haas_control = self.config.haas_control();
        let mut command = format!(
            "ip link set {INTERFACE} up && ip address add {address} dev {INTERFACE} \
             && ip route add {haas_control} dev {INTERFACE}"
        );
        if self.config.outbound() {
            command.push_str(&format!(
                " && ip route add default dev {INTERFACE} \
                 && echo 'nameserver {haas_control}' > /etc/resolv.conf"
            ));
        }

        GuestCommand::new(&["sh", "-c", &command])
    }

    /// Sends `packet`, which the guest sent on its card, where
    /// [`NetworkRelayConfig::next_hop`] says: to the relay of the instance it
    /// gives, or to the gateway. A packet that goes nowhere is dropped, as a
    /// network drops what it can't deliver.
    fn forward_packet(&self, packet: Vec<u8>) {
        match self.config.next_hop(self.control.instance().id, &packet) {
            Some(NextHop::Instance(owner)) => {
                self.control
                    .send_message(NetworkRelay::address(owner), Value::Binary(packet));
            }
            Some(NextHop::Gateway) => self.gateway.receive(packet, &self.control),
            None => {}
        }
    }
}

#[async_trait]
impl Capability for NetworkRelay {
    fn load(state: Value, control: Control) -> Self {
        let NetworkRelaySave {
            config,
            connections,
        } = NetworkRelaySave::from(state);
        if let Some(network) = &config.network {
            assert!(network.is_valid(), "The session has valid IPv4 assignments");
        }

        NetworkRelay {
            gateway: Gateway::start(&control, config.clone(), connections),
            config,
            control,
        }
    }

    /// Saves the config, and the guest's connections the gateway keeps
    /// ([`Gateway::save`]).
    fn save(&self) -> Value {
        Value::from(NetworkRelaySave {
            config: self.config.clone(),
            connections: self.gateway.save(),
        })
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

    async fn on_event(&self, event: CapabilityEvent) -> Result<(), Fault> {
        match event {
            CapabilityEvent::CheckpointPreStateChange => {}
            CapabilityEvent::CheckpointPostStateChange => {
                // A drive is offline exactly while the VM is off
                // ([`domain::Domain::drive`]).
                if self.control.drive().is_some() {
                    self.gateway.guest_shut_down();
                }
                self.gateway.checkpoint_taken();
            }
            CapabilityEvent::CheckpointComplete(_) => self.gateway.checkpoint_complete(),
        }

        Ok(())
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
