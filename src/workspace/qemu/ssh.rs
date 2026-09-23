use anyhow::{Context, Result, ensure};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

use super::{OP_TIMEOUT, config::SshConfig, process::checked};

#[derive(Debug)]
pub struct CommandOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}

impl CommandOutput {
    pub fn success(&self) -> bool {
        self.exit_code == 0
    }
}

/// OpenSSH access to the guest through its forwarded loopback port.
pub(super) struct Ssh {
    config: SshConfig,
    port: u16,
    known_hosts: PathBuf,
}

impl Ssh {
    pub(super) fn new(config: SshConfig, port: u16, runtime: &Path) -> Self {
        Self {
            config,
            port,
            known_hosts: runtime.join("known_hosts"),
        }
    }

    pub(super) async fn ready(&self) -> bool {
        matches!(self.exec_with_input("true", &[], None).await, Ok(out) if out.success())
    }

    /// Send stdin while draining output. Timeout stops SSH, but may leave the guest process running.
    pub(super) async fn exec_with_input(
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

    /// Copy a host file to an absolute guest path using OpenSSH scp. The source
    /// must already be canonical; the caller resolves it.
    pub(super) async fn scp_to(&self, source: &Path, destination: &str) -> Result<()> {
        ensure!(
            Path::new(destination).is_absolute(),
            "SCP destination must be absolute"
        );
        let mut cmd = self.command("scp");
        cmd.arg("--")
            .arg(source)
            .arg(format!("{}@127.0.0.1:{destination}", self.config.user));

        checked(&mut cmd).await.context("Copy file to guest")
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
