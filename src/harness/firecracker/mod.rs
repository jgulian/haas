//! The harness microVM: a Firecracker VM that runs a harness unmodified, from the root filesystem
//! `src/harness/image/build.py` builds (its `init` says how the guest's root is set up). The
//! harness manager starts commands in the guest through the image's agent, over vsock, and
//! reaches the host's endpoints from the guest and the guest's files from the host through it
//! too, as the agent's documentation lists; the microVM runs nothing harness-specific of its own.
//! The guest has no network: what it reaches on the host is all it reaches. Start at
//! [`MicroVm::boot`].
#[cfg(test)]
mod tests;

use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Seek, SeekFrom, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
};

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpStream, UnixListener, UnixStream},
    process::{Child, Command},
    task::JoinSet,
};

use super::Assets;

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

/// How big a microVM is.
#[derive(Clone, Copy, Debug)]
pub(super) struct Shape {
    vcpus: u32,
    memory_mib: u32,
}

/// How big every harness microVM is.
pub(super) const HARNESS: Shape = Shape {
    vcpus: 2,
    memory_mib: 2048,
};

/// A command for the agent to run in the guest to completion. `env` adds to the agent's own
/// environment.
#[derive(Clone, Debug, Default, Serialize)]
pub(super) struct GuestCommand {
    argv: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) env: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cwd: Option<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub(super) stdin: String,
}

impl GuestCommand {
    pub(super) fn new(argv: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            argv: argv.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }
}

/// How a [`GuestCommand`] exited.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub(super) struct GuestOutput {
    pub(super) exit_code: i32,
    pub(super) stdout: String,
    pub(super) stderr: String,
}

/// One change to a file a [`Mirror`] follows: the file is now its first `offset` bytes followed
/// by `data`. `path` is relative to the mirrored directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct FileChange {
    pub(super) path: PathBuf,
    offset: u64,
    data: Vec<u8>,
}

/// A [`FileChange`] as the agent sends it.
#[derive(Deserialize)]
struct SentChange {
    path: PathBuf,
    offset: u64,
    data: String,
}

/// The changes to the files under one guest directory, as they happen.
pub(super) struct Mirror {
    lines: Lines<BufReader<UnixStream>>,
}

/// A running harness microVM. Owns the Firecracker process, killed on drop, the directory
/// holding its sockets, configuration and console log, and the tasks carrying its forwarded
/// connections.
pub(super) struct MicroVm {
    child: Child,
    directory: TempDir,
    forwards: JoinSet<()>,
}

impl MicroVm {
    /// Boots a microVM from `assets` and waits until its agent says it listens. Nothing is
    /// timed: a guest that panics or whose init dies makes Firecracker exit (`panic=1`), which
    /// ends the wait. A caller that wants a bound puts one around this.
    ///
    /// # Errors
    /// Firecracker can't start, or exits before the agent is ready; the error carries the end of
    /// the console log.
    pub(super) async fn boot(assets: &Assets, shape: Shape) -> Result<Self> {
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
        let mut vm = Self {
            child,
            directory,
            forwards: JoinSet::new(),
        };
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

    /// Sends the agent `request` and reads its answer line, on a connection of its own that
    /// carries whatever follows the answer.
    ///
    /// # Errors
    /// The agent can't be reached, or its answer isn't JSON.
    async fn ask(&self, request: &Value) -> Result<(Value, BufReader<UnixStream>)> {
        let mut stream = self.connect().await.context("connect to the agent")?;
        let mut line = serde_json::to_vec(request)?;
        line.push(b'\n');
        stream.get_mut().write_all(&line).await?;
        let mut answer = String::new();
        stream.read_line(&mut answer).await?;
        let answer = serde_json::from_str(&answer)
            .with_context(|| format!("parse the agent's answer {answer:?}"))?;

        Ok((answer, stream))
    }

    /// Runs `command` in the guest to completion.
    ///
    /// # Errors
    /// The agent can't be reached, the command can't start, or the reply isn't the agent's.
    pub(super) async fn run(&self, command: &GuestCommand) -> Result<GuestOutput> {
        let (answer, _) = self.ask(&serde_json::to_value(command)?).await?;
        if let Some(error) = answer["error"].as_str() {
            bail!("Run {:?} in the guest: {error}", command.argv);
        }

        serde_json::from_value(answer).context("parse the agent's reply")
    }

    /// Starts `command` in the guest and returns the connection that is its standard input and
    /// output. Closing it kills the process; the process exiting closes it.
    ///
    /// # Errors
    /// The agent can't be reached, or the command can't start.
    pub(super) async fn spawn(&self, command: &GuestCommand) -> Result<UnixStream> {
        ensure!(
            command.stdin.is_empty(),
            "a streamed command reads its input from the connection"
        );
        let mut request = serde_json::to_value(command)?;
        request["stream"] = Value::Bool(true);
        let (answer, stream) = self.ask(&request).await?;
        ensure!(
            answer["started"] == true,
            "Start {:?} in the guest: {answer}",
            command.argv
        );
        ensure!(
            stream.buffer().is_empty(),
            "the agent wrote past its answer before the process did"
        );

        Ok(stream.into_inner())
    }

    /// Carries each connection to the guest's `127.0.0.1:<port>` to `target` on the host, for as
    /// long as the microVM runs.
    ///
    /// # Errors
    /// The host's end can't listen, or the agent refuses to.
    pub(super) async fn forward(&mut self, port: u32, target: SocketAddr) -> Result<()> {
        let listener = UnixListener::bind(self.directory.path().join(format!("vsock.sock_{port}")))
            .with_context(|| format!("listen for the guest's port {port}"))?;
        self.forwards.spawn(async move {
            while let Ok((mut guest, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let Ok(mut host) = TcpStream::connect(target).await else {
                        return;
                    };
                    // Ends once either side closes, and then nobody waits for the rest.
                    let _ = tokio::io::copy_bidirectional(&mut guest, &mut host).await;
                });
            }
        });
        let (answer, _) = self.ask(&json!({ "forward": port })).await?;
        ensure!(
            answer["forwarding"] == port,
            "Forward the guest's port {port}: {answer}"
        );

        Ok(())
    }

    /// Follows the files under the guest's `directory` whose first component is one of `names`,
    /// from now on.
    ///
    /// # Errors
    /// The agent can't be reached, or can't watch the directory.
    pub(super) async fn mirror(&self, directory: &str, names: &[&str]) -> Result<Mirror> {
        let (answer, stream) = self
            .ask(&json!({ "mirror": directory, "names": names }))
            .await?;
        ensure!(
            answer["watching"] == true,
            "Mirror the guest's {directory}: {answer}"
        );

        Ok(Mirror {
            lines: stream.lines(),
        })
    }

    /// Stops the microVM at once. The guest has nothing to flush: see the image's `init`.
    ///
    /// # Errors
    /// Firecracker can't be killed or waited on.
    pub(super) async fn shutdown(mut self) -> Result<()> {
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

impl Mirror {
    /// The next change. Cancel safe.
    ///
    /// # Errors
    /// The connection to the agent ended, or it sent something that isn't a change.
    pub(super) async fn next(&mut self) -> Result<FileChange> {
        let Some(line) = self.lines.next_line().await.context("read the mirror")? else {
            bail!("the guest stopped mirroring");
        };
        let sent: SentChange =
            serde_json::from_str(&line).with_context(|| format!("parse the change {line:?}"))?;
        ensure!(
            sent.path.is_relative()
                && sent
                    .path
                    .components()
                    .all(|component| matches!(component, std::path::Component::Normal(_))),
            "the guest named a file outside the mirror: {}",
            sent.path.display()
        );

        Ok(FileChange {
            path: sent.path,
            offset: sent.offset,
            data: STANDARD
                .decode(sent.data)
                .context("decode the change's data")?,
        })
    }
}

impl FileChange {
    /// Makes the file at `path` under `root` match the guest's, creating it and its
    /// directories.
    ///
    /// # Errors
    /// The file can't be written.
    pub(super) fn apply(&self, root: &Path) -> Result<()> {
        let path = root.join(&self.path);
        std::fs::create_dir_all(path.parent().expect("a mirrored file is in the mirror"))?;
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("open {}", path.display()))?;
        file.set_len(self.offset)?;
        file.seek(SeekFrom::Start(self.offset))?;
        file.write_all(&self.data)
            .with_context(|| format!("write {}", path.display()))
    }
}
