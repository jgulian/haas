use async_trait::async_trait;
use rmpv::Value;

use crate::binary;
use domain::shell::GuestCommand;
use domain::{DriveError, Fault};
use haas_guest_tools::PATH as GUEST_TOOLS_PATH;
use harness::{TurnEvent, WORKSPACE};
use machine::{Capability, CapabilityAddress, CapabilityEvent, Control, VmStateChange};

/// TCP port `codex-exec-server` listens on, on each of the guest's addresses.
pub const PORT: u16 = 4501;

const EXEC_SERVER_BINARY_NAME: &str = "codex-exec-server";
const EXEC_SERVER_BINARY_SHA256: &str =
    "79e4b41b564bc3190146389ecc95d6c05ba2a20d6503e025e5fcafb47db05849";

/// Guest setup capability that installs and starts `codex-exec-server` over
/// WebSocket.
pub struct ExecServer {
    control: Control,
}

#[async_trait]
impl Capability for ExecServer {
    /// An exec server has no state of its own, so `state` is nil.
    fn load(state: Value, control: Control) -> Self {
        assert!(state.is_nil(), "An exec server's state is nil: {state:?}");

        ExecServer { control }
    }

    fn save(&self) -> Value {
        Value::Nil
    }

    /// Puts `codex-exec-server` on the drive. A drive with no room for it is
    /// the guest's fault, since only the upload a created VM's disk is made
    /// with fills its drive.
    fn on_prepare(&mut self) -> Result<(), Fault> {
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");

        binary::install(
            EXEC_SERVER_BINARY_NAME,
            EXEC_SERVER_BINARY_SHA256,
            &mut *drive,
        )
        .map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for codex exec server"),
            error => panic!(
                "Putting codex exec server on the drive only fails on a full disk: {error:?}"
            ),
        })
    }

    /// Makes [`WORKSPACE`], the directory the agent's commands run in, if it
    /// isn't there yet, and starts `codex-exec-server`.
    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let make_workspace = GuestCommand::new(&["mkdir", "-p", WORKSPACE]);
        shell.run(&make_workspace).await?.succeeded()?;
        let launch = GuestCommand::new(&[
            "sh",
            "-c",
            r#""$0" "$@" </dev/null >/dev/null 2>&1"#,
            GUEST_TOOLS_PATH,
            "start",
            "--ready-line",
            "ws://",
            "/usr/local/bin/codex-exec-server",
            "--listen",
            &format!("ws://0.0.0.0:{PORT}"),
        ]);
        shell.run(&launch).await?.succeeded()?;

        Ok(())
    }

    async fn on_event(&self, _event: CapabilityEvent) -> Result<(), Fault> {
        Ok(())
    }

    async fn on_channel_message(&self, _channel: &str, _message: Value) -> Result<(), Fault> {
        panic!("ExecServer doesn't open guest channels");
    }

    /// Takes a [`TurnEvent`] from the agent's capability and keeps the VM on only
    /// during the agent's turn: it requests a checkpoint that boots the VM
    /// when the turn starts, and one that shuts it down when the turn ends.
    async fn on_capability_message(
        &self,
        _machine: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        let event: TurnEvent =
            rmpv::ext::from_value(message).expect("An agent sends its exec server turn events");
        let state_change = match event {
            TurnEvent::Started => VmStateChange::Boot,
            TurnEvent::Ended => VmStateChange::Shutdown,
        };
        self.control.request_checkpoint(false, state_change);

        Ok(())
    }
}
