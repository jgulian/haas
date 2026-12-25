use async_trait::async_trait;
use rmpv::Value;
use serde::{Deserialize, Serialize};

use crate::{
    Capability, CapabilityAddress, CapabilityEvent, Control, MessageTarget, VmStateChange,
};
use domain::Fault;
use domain::shell::GuestCommand;

/// Configuration for [`TestingCapability`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestingCapabilityConfig;

impl From<TestingCapabilityConfig> for Value {
    fn from(_config: TestingCapabilityConfig) -> Value {
        Value::Nil
    }
}

impl From<Value> for TestingCapabilityConfig {
    fn from(value: Value) -> TestingCapabilityConfig {
        assert_eq!(value, Value::Nil, "TestingCapability has no saved state");

        TestingCapabilityConfig
    }
}

/// Action executed by [`TestingCapability`] when decoded from a guest channel
/// or capability message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TestingAction {
    /// Forwards `value` to a guest channel via [`Control::send_message`].
    SendToChannel { channel: String, value: Value },
    /// Forwards `value` to a capability via [`Control::send_message`].
    SendToCapability {
        machine: usize,
        name: String,
        value: Value,
    },
    /// Requests a checkpoint and state change via
    /// [`Control::request_checkpoint`].
    RequestCheckpoint {
        frozen: bool,
        #[serde(with = "vm_state_change")]
        state_change: VmStateChange,
    },
}

impl TestingAction {
    /// Applies this action to `control`.
    fn execute(self, control: &Control) {
        match self {
            TestingAction::SendToChannel { channel, value } => {
                control.send_message(MessageTarget::Channel(channel), value);
            }
            TestingAction::SendToCapability {
                machine,
                name,
                value,
            } => {
                control.send_message(
                    MessageTarget::Capability(CapabilityAddress { machine, name }),
                    value,
                );
            }
            TestingAction::RequestCheckpoint {
                frozen,
                state_change,
            } => control.request_checkpoint(frozen, state_change),
        }
    }
}

impl From<TestingAction> for Value {
    fn from(action: TestingAction) -> Value {
        rmpv::ext::to_value(action).expect("TestingAction serializes to a msgpack value")
    }
}

/// Test-only [`Capability`] enabled by the `testing` feature that decodes
/// [`TestingAction`] messages from its guest channel or incoming capability
/// messages and runs them on [`Control`]. Tests also run commands in its guest
/// through it ([`Self::run_in_guest`]).
pub struct TestingCapability {
    control: Control,
}

impl TestingCapability {
    /// Capability name and guest channel name owned by [`TestingCapability`].
    pub const NAME: &str = "testing";

    /// Address targeting [`TestingCapability`] on `machine`.
    pub fn address(machine: usize) -> CapabilityAddress {
        CapabilityAddress {
            machine,
            name: Self::NAME.to_owned(),
        }
    }

    /// Runs `argv` on the guest's shell ([`Control::shell`]) while the machine
    /// is on, and gives its exit status and what it printed, its errors
    /// included. The kernel's messages go to the same console, so it stops the
    /// kernel printing them there first.
    pub async fn run_in_guest(&self, argv: &[&str]) -> (i32, String) {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A running machine has a shell");
        shell
            .run(&GuestCommand::new(&["dmesg", "-n", "1"]))
            .await
            .expect("The guest's shell answers")
            .succeeded()
            .expect("The kernel's console log level can be set");
        let ran = shell
            .run(&GuestCommand::new(argv))
            .await
            .expect("The guest's shell answers");

        (ran.exit_code, ran.output)
    }
}

#[async_trait]
impl Capability for TestingCapability {
    fn name() -> &'static str {
        Self::NAME
    }

    fn load(state: Value, control: Control) -> Self {
        let _ = TestingCapabilityConfig::from(state);

        TestingCapability { control }
    }

    fn save(&self) -> Value {
        Value::Nil
    }

    fn on_prepare(&mut self) -> Result<(), Fault> {
        self.control.open_channel(Self::NAME);

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        Ok(())
    }

    async fn on_event(&self, _event: CapabilityEvent) -> Result<(), Fault> {
        Ok(())
    }

    async fn on_channel_message(&self, channel: &str, message: Value) -> Result<(), Fault> {
        assert_eq!(
            channel,
            Self::NAME,
            "TestingCapability only receives messages from its own channel"
        );
        let action: TestingAction = rmpv::ext::from_value(message)
            .map_err(|_| Fault::Guest("testing: A message that isn't a TestingAction"))?;
        action.execute(&self.control);

        Ok(())
    }

    async fn on_capability_message(
        &self,
        _machine: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        let action: TestingAction = rmpv::ext::from_value(message)
            .expect("A capability message to TestingCapability is a TestingAction");
        action.execute(&self.control);

        Ok(())
    }
}

/// Encodes [`VmStateChange`] as a snake-case string so msgpack maps from Rust
/// and the guest match.
mod vm_state_change {
    use serde::{Deserialize, Deserializer, Serializer, de};

    use crate::VmStateChange;

    /// Serializes `value` as a snake-case variant name.
    pub(super) fn serialize<S: Serializer>(
        value: &VmStateChange,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let name = match value {
            VmStateChange::None => "none",
            VmStateChange::Boot => "boot",
            VmStateChange::Shutdown => "shutdown",
            VmStateChange::ForceShutdown => "force_shutdown",
        };

        serializer.serialize_str(name)
    }

    /// Deserializes a snake-case variant name into a [`VmStateChange`].
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<VmStateChange, D::Error> {
        let name = String::deserialize(deserializer)?;

        match name.as_str() {
            "none" => Ok(VmStateChange::None),
            "boot" => Ok(VmStateChange::Boot),
            "shutdown" => Ok(VmStateChange::Shutdown),
            "force_shutdown" => Ok(VmStateChange::ForceShutdown),
            _ => Err(de::Error::unknown_variant(
                &name,
                &["none", "boot", "shutdown", "force_shutdown"],
            )),
        }
    }
}
