#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use serde_json::json;
use std::{
    fs::File,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

use super::{
    super::{
        config::{CHANNEL_NIC, GUEST_USER},
        host::OP_TIMEOUT,
    },
    Qmp,
};
use crate::vm::CommandOutput;

/// A running VM's guest, for running commands in it: OpenSSH as [`GUEST_USER`], through the
/// loopback port QEMU forwards to port 22 on the guest's restricted network, `eth0`. Callers
/// borrow it from the VM, so no save can stop the guest while a command runs.
///
/// Hides the connection options: batch mode, the VM's own known-hosts file, and its identity.
pub struct Guest {
    identity: Option<PathBuf>,
    port: u16,
    known_hosts: PathBuf,
}

impl Guest {
    /// QEMU's arguments for `eth0`, which carries only SSH from the host: `restrict=on` cuts
    /// the guest off from the internet and the host's services, and IPv6 is off. QEMU binds
    /// the forward itself (port 0), so no other process can take the port first.
    pub(crate) fn qemu_arguments() -> [String; 4] {
        [
            "-netdev".into(),
            "user,id=net0,restrict=on,ipv6=off,hostfwd=tcp:127.0.0.1:0-:22".into(),
            "-device".into(),
            CHANNEL_NIC.device("net0"),
        ]
    }

    /// Reaches the guest of the QEMU process that `qmp` controls, logging in with `identity`
    /// and recording host keys in `known_hosts`.
    ///
    /// # Errors
    /// - QMP fails, or QEMU reports no SSH forward. QMP has no structured query for user-mode
    ///   forwards, so the port is read from the `info usernet` table.
    pub(crate) async fn connect(
        qmp: &Qmp,
        identity: Option<PathBuf>,
        known_hosts: PathBuf,
    ) -> Result<Self> {
        let table = qmp
            .execute(
                "human-monitor-command",
                json!({ "command-line": "info usernet" }),
            )
            .await?;
        let port = forwarded_ssh_port(table.as_str().context("info usernet returned no text")?)?;

        Ok(Self {
            identity,
            port,
            known_hosts,
        })
    }

    pub async fn exec(&self, command: &str) -> Result<CommandOutput> {
        self.exec_with_input(command, &[], None).await
    }

    pub(crate) async fn ready(&self) -> bool {
        matches!(self.exec_with_input("true", &[], None).await, Ok(out) if out.success())
    }

    /// Runs `command` in the guest, sending `input` on stdin while draining output.
    ///
    /// A non-zero exit status is returned in [`CommandOutput`], not as an error.
    ///
    /// # Errors
    /// - SSH cannot start, stdin cannot be written to a command that succeeded, or the
    ///   command exceeds `duration` (default [`OP_TIMEOUT`]). A timeout stops SSH but may
    ///   leave the guest process running.
    pub async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        duration: Option<Duration>,
    ) -> Result<CommandOutput> {
        let mut cmd = self.command("ssh");
        cmd.arg(format!("{GUEST_USER}@127.0.0.1"))
            .arg(command)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let output = timeout(duration.unwrap_or(OP_TIMEOUT), async {
            let mut child = cmd.spawn().context("Start SSH command")?;
            let mut stdin = child.stdin.take().context("SSH stdin is missing")?;
            let (written, output) = tokio::join!(
                async move { stdin.write_all(input).await },
                child.wait_with_output(),
            );
            let output = output?;

            // A rejected command may close stdin early; preserve its stderr/exit code.
            if output.status.success() {
                written.context("Write SSH stdin")?;
            }

            Ok::<_, anyhow::Error>(output)
        })
        .await
        .context("SSH command timeout (remote process may still run)")??;

        Ok(CommandOutput {
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            exit_code: output.status.code().unwrap_or(-1),
        })
    }

    /// Runs `command` in the guest with stdin read from the host file `input` and stdout
    /// written to the host file `output`, so bytes pass unchanged and none are held in memory.
    /// Without `input` stdin is empty; without `output` stdout is captured as with
    /// [`Self::exec_with_input`].
    ///
    /// A non-zero exit status is returned in [`CommandOutput`], not as an error.
    ///
    /// # Errors
    /// - A host file can't be opened or created, SSH cannot start, or the command exceeds
    ///   `duration`. A timeout stops SSH but may leave the guest process running.
    pub async fn exec_files(
        &self,
        command: &str,
        input: Option<&Path>,
        output: Option<&Path>,
        duration: Duration,
    ) -> Result<CommandOutput> {
        let stdin = match input {
            Some(path) => {
                Stdio::from(File::open(path).with_context(|| format!("Open {}", path.display()))?)
            }
            None => Stdio::null(),
        };
        let stdout = match output {
            Some(path) => Stdio::from(
                File::create(path).with_context(|| format!("Create {}", path.display()))?,
            ),
            None => Stdio::piped(),
        };
        let mut cmd = self.command("ssh");
        cmd.arg(format!("{GUEST_USER}@127.0.0.1"))
            .arg(command)
            .stdin(stdin)
            .stdout(stdout)
            .stderr(Stdio::piped());

        // `output()` would replace the configured stdout with a pipe.
        let child = cmd.spawn().context("Start SSH command")?;
        let output = timeout(duration, child.wait_with_output())
            .await
            .context("SSH command timeout (remote process may still run)")?
            .context("Run SSH command")?;

        Ok(CommandOutput {
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            exit_code: output.status.code().unwrap_or(-1),
        })
    }

    fn command(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);

        cmd.args([
            "-F",
            "/dev/null",
            "-o",
            "BatchMode=yes",
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-o",
            "ConnectTimeout=10",
            "-o",
            "GlobalKnownHostsFile=/dev/null",
        ])
        .arg("-o")
        .arg(format!("UserKnownHostsFile={}", self.known_hosts.display()))
        .arg("-o")
        .arg(format!("Port={}", self.port));
        if let Some(key) = &self.identity {
            cmd.arg("-i").arg(key);
        }

        cmd.kill_on_drop(true);

        cmd
    }
}

fn forwarded_ssh_port(table: &str) -> Result<u16> {
    table
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .find_map(|fields| match fields.as_slice() {
            ["TCP[HOST_FORWARD]", _, _, port, _, "22", ..] => Some(port.parse()),
            _ => None,
        })
        .context("QEMU reported no SSH forward")?
        .context("Invalid SSH forward port")
}
