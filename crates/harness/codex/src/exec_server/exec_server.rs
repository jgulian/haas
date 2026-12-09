use std::path::{Path, PathBuf};

use async_trait::async_trait;
use rmpv::Value;

use super::config::ExecServerConfig;
use super::workspace_archive::WorkspaceArchive;
use crate::binary;
use domain::shell::GuestCommand;
use domain::{DriveError, Fault, PROGRAMS};
use harness::{TurnEvent, WORKSPACE};
use machine::{Capability, CapabilityAddress, Control, VmStateChange};

/// Loopback TCP port `codex-exec-server` listens on inside the guest.
pub const PORT: u16 = 4501;

/// The path on an agent's network relay that the app server reaches the exec
/// server by, which the agent's relay has to route to [`PORT`] in the exec
/// server's machine. It's the root because the relay forwards a request's path
/// unchanged and `codex-exec-server` only answers on the root, so for now this
/// route takes every path on the agent's relay.
pub const RELAY_PATH: &str = "/";

const EXEC_SERVER_BINARY_NAME: &str = "codex-exec-server";
const EXEC_SERVER_BINARY_SHA256: &str =
    "79e4b41b564bc3190146389ecc95d6c05ba2a20d6503e025e5fcafb47db05849";

/// Where on the drive the workspace archive waits, from prepare until the VM's
/// first boot unpacks it into [`WORKSPACE`] and removes it.
fn workspace_archive_path() -> PathBuf {
    Path::new(PROGRAMS).join("workspace.tar.gz")
}

/// Guest setup capability that installs and starts `codex-exec-server` over
/// WebSocket.
pub struct ExecServer {
    control: Control,
    /// The archive [`Capability::on_prepare`] puts on the drive, which it no
    /// longer holds once it has.
    workspace_archive: Option<WorkspaceArchive>,
}

#[async_trait]
impl Capability for ExecServer {
    fn load(state: Value, control: Control) -> Self {
        let ExecServerConfig { workspace_archive } = ExecServerConfig::from(state);

        ExecServer {
            control,
            workspace_archive,
        }
    }

    /// Saves the archive it still holds: none once it's prepared.
    fn save(&self) -> Value {
        Value::from(ExecServerConfig {
            workspace_archive: self.workspace_archive.clone(),
        })
    }

    /// Puts `codex-exec-server` on the drive, and the workspace archive, if
    /// there is one, for [`Capability::on_boot`] to unpack.
    fn on_prepare(&mut self) -> Result<(), Fault> {
        let workspace_archive = self.workspace_archive.take();
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");
        let mut write = || -> Result<(), DriveError> {
            drive.write(
                &Path::new(PROGRAMS).join("exec_server.py"),
                include_bytes!("exec_server.py"),
            )?;
            if let Some(WorkspaceArchive(archive)) = &workspace_archive {
                drive.write(&workspace_archive_path(), archive)?;
            }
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

    /// Makes [`WORKSPACE`], the directory the agent's commands run in, if it
    /// isn't there yet, unpacks the workspace archive into it if the drive
    /// still holds one, then removes the archive, and starts
    /// `codex-exec-server`. An archive `tar` can't unpack fails the boot
    /// with the guest's fault.
    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let workspace_archive = workspace_archive_path();
        let make_workspace = GuestCommand::new(&[
            "sh",
            "-c",
            r#"mkdir -p "$0" && if [ -e "$1" ]; then tar -xzf "$1" -C "$0" && rm "$1"; fi"#,
            WORKSPACE,
            workspace_archive
                .to_str()
                .expect("The workspace archive's path is UTF-8"),
        ]);
        shell.run(&make_workspace).await?.succeeded()?;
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

    /// Takes a [`TurnEvent`] from the agent's harness and keeps the VM on only
    /// during the agent's turn: it requests a checkpoint that boots the VM
    /// when the turn starts, and one that shuts it down when the turn ends.
    async fn on_capability_message(
        &self,
        _machine: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        let event: TurnEvent =
            rmpv::ext::from_value(message).expect("A harness sends the exec server turn events");
        let state_change = match event {
            TurnEvent::Started => VmStateChange::Boot,
            TurnEvent::Ended => VmStateChange::Shutdown,
        };
        self.control.request_checkpoint(false, state_change);

        Ok(())
    }
}
