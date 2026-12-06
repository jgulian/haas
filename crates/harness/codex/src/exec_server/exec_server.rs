use std::path::Path;

use async_trait::async_trait;
use rmpv::Value;

use super::config::ExecServerConfig;
use crate::binary;
use domain::{DriveError, Fault, PROGRAMS, shell::GuestCommand};
use machine::{Capability, CapabilityAddress, Control};

/// Loopback TCP port `codex-exec-server` listens on inside the guest.
pub const PORT: u16 = 4501;

const EXEC_SERVER_BINARY_NAME: &str = "codex-exec-server";
const EXEC_SERVER_BINARY_SHA256: &str =
    "79e4b41b564bc3190146389ecc95d6c05ba2a20d6503e025e5fcafb47db05849";

/// Guest setup capability that installs and starts `codex-exec-server` over WebSocket.
pub struct ExecServer {
    control: Control,
}

#[async_trait]
impl Capability for ExecServer {
    fn load(state: Value, control: Control) -> Self {
        let _ = ExecServerConfig::from(state);

        ExecServer { control }
    }

    fn save(&self) -> Value {
        Value::Nil
    }

    fn on_prepare(&mut self) -> Result<(), Fault> {
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");
        let mut write = || -> Result<(), DriveError> {
            drive.write(
                &Path::new(PROGRAMS).join("exec_server.py"),
                include_bytes!("exec_server.py"),
            )?;
            binary::install(
                EXEC_SERVER_BINARY_NAME,
                EXEC_SERVER_BINARY_SHA256,
                &mut *drive,
            )
        };
        write().map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for codex exec server"),
            error => panic!(
                "Putting codex exec server on the drive only fails on a full disk: {error:?}"
            ),
        })
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let launch = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/exec_server.py" "$@" </dev/null >/dev/null 2>&1"#,
            PROGRAMS,
            "/usr/local/bin/codex-exec-server",
            "--listen",
            &format!("ws://127.0.0.1:{PORT}"),
        ]);
        shell.run(&launch).await?.succeeded()?;

        Ok(())
    }

    async fn on_channel_message(&self, _channel: &str, _message: Value) -> Result<(), Fault> {
        panic!("ExecServer doesn't open guest channels");
    }

    async fn on_capability_message(
        &self,
        _machine: CapabilityAddress,
        _message: Value,
    ) -> Result<(), Fault> {
        panic!("ExecServer doesn't receive capability messages");
    }
}
