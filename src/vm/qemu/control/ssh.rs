use anyhow::{Context, Result};
use std::{
    fs::File,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

use super::super::{config::SshConfig, host::OP_TIMEOUT};
use crate::vm::CommandOutput;

/// OpenSSH access to the guest through its forwarded loopback port.
///
/// Hides the connection options: batch mode, the VM's own known-hosts file, and its identity.
pub(crate) struct Ssh {
    config: SshConfig,
    port: u16,
    known_hosts: PathBuf,
}

impl Ssh {
    pub(crate) fn new(config: SshConfig, port: u16, known_hosts: PathBuf) -> Self {
        Self {
            config,
            port,
            known_hosts,
        }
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
    pub(crate) async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        duration: Option<Duration>,
    ) -> Result<CommandOutput> {
        let mut cmd = self.command("ssh");
        cmd.arg(format!("{}@127.0.0.1", self.config.user))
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
    pub(crate) async fn exec_files(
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
        cmd.arg(format!("{}@127.0.0.1", self.config.user))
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
        if let Some(key) = &self.config.identity_file {
            cmd.arg("-i").arg(key);
        }

        cmd.kill_on_drop(true);

        cmd
    }
}
