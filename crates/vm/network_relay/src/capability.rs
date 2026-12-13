use std::any::type_name;
use std::path::Path;

use async_trait::async_trait;
use rmpv::Value;

use crate::config::NetworkRelayConfig;
use crate::session_network::{self, PREFIX_LENGTH};
use domain::shell::GuestCommand;
use domain::{DriveError, Fault, PROGRAMS};
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

const CHANNEL: &str = "interface";
const SCRIPT: &[u8] = include_bytes!("interface.py");
/// The guest's tun interface, which `interface.py` makes.
const INTERFACE: &str = "haas0";

/// Forwards IPv4 packets between the guest's tun interface, over the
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
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");
        drive
            .write(&Path::new(PROGRAMS).join("interface.py"), SCRIPT)
            .map_err(|error| match error {
                DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for network"),
                error => {
                    panic!(
                        "Putting network relay on the drive only fails on a full disk: {error:?}"
                    )
                }
            })?;
        drop(drive);
        self.control.open_channel(CHANNEL);

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");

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
        assert_eq!(
            channel, CHANNEL,
            "NetworkRelay only receives messages from its own channel"
        );

        self.forward_packet(message)
    }

    /// Writes `message`, a packet another instance's relay sent, to the
    /// guest's tun interface.
    async fn on_capability_message(
        &self,
        _from: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        assert!(
            matches!(message, Value::Binary(_)),
            "A capability message to NetworkRelay is a packet"
        );
        self.control
            .send_message(MessageTarget::Channel(CHANNEL.to_owned()), message);

        Ok(())
    }
}
