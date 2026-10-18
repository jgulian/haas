//! The harness microVM: a Firecracker VM that runs a harness unmodified, from the root filesystem
//! `src/harness/image/build.py` builds (its `init` says how the guest's root is set up). The
//! harness manager starts commands in the guest through the image's agent, over vsock; the
//! microVM runs nothing harness-specific of its own. Start at [`MicroVm::boot`].
#[cfg(test)]
mod tests;

use std::{
    collections::BTreeMap,
    fs::File,
    path::{Path, PathBuf},
    process::Stdio,
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    process::{Child, Command},
};

/// The vsock port the agent listens on. It reads it from the kernel command line.
const AGENT_PORT: u32 = 1024;

/// The guest's vsock context ID. Each microVM has its own vsock socket, so every one can use it.
const GUEST_CID: u32 = 3;

/// The host's vsock port the agent connects to once it listens. It reads it from the kernel
/// command line. Firecracker hands a guest's connection to port P to the Unix socket
/// `<uds_path>_P`.
const READY_PORT: u32 = 1025;

/// The kernel command line: a serial console, and PID 1 the image's init, on a read-only root.
/// The agent's ports ride along as `haas.*` parameters, which the kernel leaves to userspace.
fn boot_args() -> String {
    format!(
        "console=ttyS0 reboot=k panic=1 pci=off ro init=/haas/init \
         haas.agent_port={AGENT_PORT} haas.ready_port={READY_PORT}"
    )
}

/// Where Firecracker, the guest kernel and a harness root filesystem are, as `build.py` names
/// them in its `harness.json`.
#[derive(Clone, Debug, Deserialize)]
struct Assets {
    firecracker: PathBuf,
    kernel: PathBuf,
    rootfs: PathBuf,
}

impl Assets {
    /// Reads `manifest`, whose names are relative to its own directory.
    ///
    /// # Errors
    /// The manifest can't be read, or it isn't the JSON `build.py` writes.
    fn load(manifest: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(manifest).with_context(|| {
            format!(
                "read {}; run src/harness/image/build.py",
                manifest.display()
            )
        })?;
        let names: Self =
            serde_json::from_str(&text).with_context(|| format!("parse {}", manifest.display()))?;
        let directory = manifest
            .parent()
            .expect("a manifest path names a file in a directory");
        Ok(Self {
            firecracker: directory.join(names.firecracker),
            kernel: directory.join(names.kernel),
            rootfs: directory.join(names.rootfs),
        })
    }
}

/// How big a microVM is.
#[derive(Clone, Copy, Debug)]
struct Shape {
    vcpus: u32,
    memory_mib: u32,
}

/// A command for the agent to run in the guest to completion. `env` adds to the agent's own
/// environment.
#[derive(Clone, Debug, Default, Serialize)]
struct GuestCommand {
    argv: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    env: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cwd: Option<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    stdin: String,
}

impl GuestCommand {
    fn new(argv: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            argv: argv.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }
}

/// How a [`GuestCommand`] exited.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct GuestOutput {
    exit_code: i32,
    stdout: String,
    stderr: String,
}

/// The agent's answer: the command's output, or why it could not start.
#[derive(Deserialize)]
#[serde(untagged)]
enum AgentReply {
    Exited(GuestOutput),
    Failed { error: String },
}

/// A running harness microVM. Owns the Firecracker process, killed on drop, and the directory
/// holding its sockets, configuration and console log.
struct MicroVm {
    child: Child,
    directory: TempDir,
}

impl MicroVm {
    /// Boots a microVM from `assets` and waits until its agent says it listens. Nothing is
    /// timed: a guest that panics or whose init dies makes Firecracker exit (`panic=1`), which
    /// ends the wait. A caller that wants a bound puts one around this.
    ///
    /// # Errors
    /// Firecracker can't start, or exits before the agent is ready; the error carries the end of
    /// the console log.
    async fn boot(assets: &Assets, shape: Shape) -> Result<Self> {
        // Short, so the socket paths fit in a Unix socket address.
        let directory = tempfile::Builder::new()
            .prefix("haas-fc-")
            .tempdir()
            .context("create the microVM directory")?;
        let config = json!({
            "boot-source": {
                "kernel_image_path": assets.kernel,
                "boot_args": boot_args(),
            },
            "drives": [{
                "drive_id": "rootfs",
                "path_on_host": assets.rootfs,
                "is_root_device": true,
                "is_read_only": true,
            }],
            "machine-config": {
                "vcpu_count": shape.vcpus,
                "mem_size_mib": shape.memory_mib,
            },
            "vsock": {
                "guest_cid": GUEST_CID,
                "uds_path": directory.path().join("vsock.sock"),
            },
        });
        // Bound before Firecracker starts, so the agent's ready connection always finds it.
        let ready = UnixListener::bind(directory.path().join(format!("vsock.sock_{READY_PORT}")))
            .context("listen for the agent's ready connection")?;
        let config_path = directory.path().join("vm.json");
        std::fs::write(&config_path, serde_json::to_vec_pretty(&config)?)
            .context("write the microVM configuration")?;
        let console =
            File::create(directory.path().join("console.log")).context("create the console log")?;
        let child = Command::new(&assets.firecracker)
            .arg("--api-sock")
            .arg(directory.path().join("api.sock"))
            .arg("--config-file")
            .arg(&config_path)
            .stdin(Stdio::null())
            .stdout(console.try_clone()?)
            .stderr(console)
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("start {}", assets.firecracker.display()))?;
        let mut vm = Self { child, directory };
        tokio::select! {
            accepted = ready.accept() => {
                accepted.context("accept the agent's ready connection")?;
            }
            status = vm.child.wait() => {
                bail!(
                    "Firecracker exited while booting ({}):\n{}",
                    status.context("wait for Firecracker")?,
                    vm.console_tail()
                );
            }
        }
        Ok(vm)
    }

    /// A connection to the agent, through Firecracker's vsock handshake: `CONNECT <port>`,
    /// answered `OK <host port>` once the guest accepts.
    async fn connect(&self) -> Result<BufReader<UnixStream>> {
        let stream = UnixStream::connect(self.directory.path().join("vsock.sock")).await?;
        let mut stream = BufReader::new(stream);
        stream
            .get_mut()
            .write_all(format!("CONNECT {AGENT_PORT}\n").as_bytes())
            .await?;
        let mut line = String::new();
        stream.read_line(&mut line).await?;
        ensure!(
            line.starts_with("OK "),
            "The agent refused the connection: {line:?}"
        );
        Ok(stream)
    }

    /// Runs `command` in the guest to completion.
    ///
    /// # Errors
    /// The agent can't be reached, the command can't start, or the reply isn't the agent's.
    async fn run(&self, command: &GuestCommand) -> Result<GuestOutput> {
        let mut stream = self.connect().await.context("connect to the agent")?;
        let mut request = serde_json::to_vec(command)?;
        request.push(b'\n');
        stream.get_mut().write_all(&request).await?;
        let mut line = String::new();
        stream.read_line(&mut line).await?;
        match serde_json::from_str(&line)
            .with_context(|| format!("parse the agent's reply {line:?}"))?
        {
            AgentReply::Exited(output) => Ok(output),
            AgentReply::Failed { error } => bail!("Run {:?} in the guest: {error}", command.argv),
        }
    }

    /// Stops the microVM at once. The guest has nothing to flush: see the image's `init`.
    ///
    /// # Errors
    /// Firecracker can't be killed or waited on.
    async fn shutdown(mut self) -> Result<()> {
        self.child.kill().await.context("kill Firecracker")
    }

    /// The last lines of the console log, for errors.
    fn console_tail(&self) -> String {
        let log =
            std::fs::read_to_string(self.directory.path().join("console.log")).unwrap_or_default();
        let lines: Vec<&str> = log.lines().collect();
        lines[lines.len().saturating_sub(20)..].join("\n")
    }
}
