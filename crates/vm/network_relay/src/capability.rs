use std::{any::type_name, path::Path};

use async_trait::async_trait;
use rmpv::Value;

use crate::config::NetworkRelayConfig;
use crate::packet::Packet;
use domain::shell::GuestCommand;
use domain::{DriveError, Fault, PROGRAMS};
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

const CHANNEL: &str = "network";
const SCRIPT: &[u8] = include_bytes!("relay.py");

/// Host end of the `network` capability, forwarding stream packets between the guest's `network`
/// channel and peer machines' `NetworkRelay` capabilities.
///
/// Eventually it will probably make sense to use `smoltcp` (or similar) to build the network stack
/// by hand if that is better for performance; that would mainly add the needed guest/VM network
/// setup in `on_prepare`.
pub struct NetworkRelay {
    config: NetworkRelayConfig,
    control: Control,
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
            drive.write(&Path::new(PROGRAMS).join("network_routes.json"), &routes)
        };
        write().map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for network"),
            error => {
                panic!("Putting network relay on the drive only fails on a full disk: {error:?}")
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
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/network.py" "$0/network_routes.json" </dev/null >/dev/null 2>&1"#,
            PROGRAMS,
        ]);
        shell.run(&start).await?.succeeded()?;

        Ok(())
    }

    async fn on_channel_message(&self, channel: &str, message: Value) -> Result<(), Fault> {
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
                    return Err(Fault::Guest(
                        "network: A packet to an unconfigured machine",
                    ));
                }
            }
            Packet::Data {
                from_opener: false, ..
            }
            | Packet::Close {
                from_opener: false, ..
            } => {}
        }

        let target = CapabilityAddress {
            machine: packet.machine(),
            name: type_name::<NetworkRelay>().to_owned(),
        };
        self.control
            .send_message(MessageTarget::Capability(target), packet.to_value());

        Ok(())
    }

    async fn on_capability_message(
        &self,
        from: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        let mut packet: Packet = rmpv::ext::from_value(message)
            .expect("A capability message to NetworkRelay is a Packet");
        packet.set_machine(from.machine);
        self.control
            .send_message(MessageTarget::Channel(CHANNEL.to_owned()), packet.to_value());

        Ok(())
    }
}
