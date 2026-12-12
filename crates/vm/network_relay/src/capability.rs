use std::any::type_name;
use std::path::Path;

use async_trait::async_trait;
use rmpv::Value;

use crate::config::NetworkRelayConfig;
use crate::packet::Packet;
use crate::session_network::{self, PREFIX_LENGTH};
use domain::shell::GuestCommand;
use domain::{DriveError, Fault, PROGRAMS};
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

const CHANNEL: &str = "network";
const SCRIPT: &[u8] = include_bytes!("relay.py");
const INTERFACE_CHANNEL: &str = "interface";
const INTERFACE_SCRIPT: &[u8] = include_bytes!("interface.py");
/// The guest's tun interface, which `interface.py` makes.
const INTERFACE: &str = "haas0";

/// Host end of the `network` capability, forwarding stream packets between the
/// guest's `network` channel and peer machines' `NetworkRelay` capabilities.
///
/// It also forwards IPv4 packets between the guest's tun interface, over the
/// `interface` channel, and the relays of the instances whose addresses on the
/// session's network ([`session_network::address`]) are their destinations.
/// Between relays a packet is a msgpack binary value. It keeps no state of its
/// own for the interface: the interface is in the VM, and packets on their way
/// are in the machine's channel and capability messages, which
/// [`machine::Machine::checkpoint_and_pause`] saves.
///
/// Eventually it will probably make sense to use `smoltcp` (or similar) to
/// build the network stack by hand if that is better for performance; that
/// would mainly add the needed guest/VM network setup in `on_prepare`.
pub struct NetworkRelay {
    config: NetworkRelayConfig,
    control: Control,
}

impl NetworkRelay {
    /// The address of the relay on `machine`.
    fn address(machine: usize) -> CapabilityAddress {
        CapabilityAddress {
            machine,
            name: type_name::<NetworkRelay>().to_owned(),
        }
    }

    /// The guest command that brings the tun interface up with this
    /// instance's address on the session's network, which routes the rest of
    /// the network to it. An instance without an address only brings it up.
    fn configure_interface(&self) -> GuestCommand {
        let mut command = format!("ip link set {INTERFACE} up");
        if let Some(address) = session_network::address(self.control.instance().id) {
            command.push_str(&format!(
                " && ip address add {address}/{PREFIX_LENGTH} dev {INTERFACE}"
            ));
        }

        GuestCommand::new(&["sh", "-c", &command])
    }

    /// Sends `message`, a packet the guest wrote to its tun interface, to the
    /// relay of the instance [`session_network::next_hop`] gives. A packet
    /// that goes nowhere is dropped, as a network drops what it can't deliver.
    fn forward_packet(&self, message: Value) -> Result<(), Fault> {
        let Value::Binary(packet) = message else {
            return Err(Fault::Guest(
                "network: An interface message that isn't a packet",
            ));
        };
        let Some(owner) = session_network::next_hop(self.control.instance().id, &packet) else {
            return Ok(());
        };
        // TODO: Check the config for whether `owner` is an instance this one can
        // send to. Right now a packet can be sent to an instance that doesn't
        // exist, which is a bug.
        self.control.send_message(
            MessageTarget::Capability(NetworkRelay::address(owner)),
            Value::Binary(packet),
        );

        Ok(())
    }
}

#[async_trait]
impl Capability for NetworkRelay {
    fn load(state: Value, control: Control) -> Self {
        NetworkRelay {
            config: NetworkRelayConfig::from(state),
            control,
        }
    }

    fn save(&self) -> Value {
        Value::from(self.config.clone())
    }

    fn on_prepare(&mut self) -> Result<(), Fault> {
        let routes = serde_json::to_vec(&self.config.routes)
            .expect("Network relay routes serialize to JSON");
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");
        let mut write = || -> Result<(), DriveError> {
            drive.write(&Path::new(PROGRAMS).join("network.py"), SCRIPT)?;
            drive.write(&Path::new(PROGRAMS).join("network_routes.json"), &routes)?;
            drive.write(&Path::new(PROGRAMS).join("interface.py"), INTERFACE_SCRIPT)
        };
        write().map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for network"),
            error => {
                panic!("Putting network relay on the drive only fails on a full disk: {error:?}")
            }
        })?;
        drop(drive);
        self.control.open_channel(CHANNEL);
        self.control.open_channel(INTERFACE_CHANNEL);

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/network.py" "$0/network_routes.json" </dev/null >/dev/null 2>&1"#,
            PROGRAMS,
        ]);
        shell.run(&start).await?.succeeded()?;

        // The QEMU guest's kernel has tun as a module, and the Firecracker
        // guest's has it built in.
        let start_interface = GuestCommand::new(&[
            "sh",
            "-c",
            r#"{ [ -e /dev/net/tun ] || modprobe tun; } && python3 -B "$0/interface.py" </dev/null >/dev/null 2>&1"#,
            PROGRAMS,
        ]);
        shell.run(&start_interface).await?.succeeded()?;
        shell.run(&self.configure_interface()).await?.succeeded()?;

        Ok(())
    }

    async fn on_channel_message(&self, channel: &str, message: Value) -> Result<(), Fault> {
        if channel == INTERFACE_CHANNEL {
            return self.forward_packet(message);
        }

        assert_eq!(
            channel, CHANNEL,
            "NetworkRelay only receives messages from its own channel"
        );
        let packet: Packet = rmpv::ext::from_value(message)
            .map_err(|_| Fault::Guest("network: A packet that isn't the expected one"))?;
        match &packet {
            Packet::Open { machine, port, .. } => {
                if !self.config.allows(*machine, *port) {
                    return Err(Fault::Guest(
                        "network: A connection to an unconfigured route",
                    ));
                }
            }
            Packet::Data {
                machine,
                from_opener: true,
                ..
            }
            | Packet::Close {
                machine,
                from_opener: true,
                ..
            } => {
                if !self.config.allows_machine(*machine) {
                    return Err(Fault::Guest("network: A packet to an unconfigured machine"));
                }
            }
            Packet::Data {
                from_opener: false, ..
            }
            | Packet::Close {
                from_opener: false, ..
            } => {}
        }

        self.control.send_message(
            MessageTarget::Capability(NetworkRelay::address(packet.machine())),
            packet.to_value(),
        );

        Ok(())
    }

    async fn on_capability_message(
        &self,
        from: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        if let Value::Binary(_) = message {
            self.control.send_message(
                MessageTarget::Channel(INTERFACE_CHANNEL.to_owned()),
                message,
            );

            return Ok(());
        }

        let mut packet: Packet = rmpv::ext::from_value(message)
            .expect("A capability message to NetworkRelay is a Packet");
        packet.set_machine(from.machine);
        self.control.send_message(
            MessageTarget::Channel(CHANNEL.to_owned()),
            packet.to_value(),
        );

        Ok(())
    }
}
