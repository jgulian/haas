mod accelerator;
mod builder;
mod helpers;
pub mod image;
mod network;
pub mod offline;
mod vm;

#[cfg(test)]
#[path = "../../../tests/autogen/qemu_protocol.rs"]
mod protocol_tests;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    process::{Child, Command},
    sync::Mutex,
    time::{Instant, sleep, timeout},
};

pub use accelerator::Accelerator;
pub use builder::QemuBuilder;
use helpers::{copy_sync, sync_file};

const OP_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SshConfig {
    pub user: String,
    /// Host loopback port. Zero chooses a free port; restores always choose anew.
    pub port: u16,
    pub identity_file: Option<PathBuf>,
}

impl Default for SshConfig {
    fn default() -> Self {
        Self {
            user: "haas".into(),
            port: 0,
            identity_file: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IcountConfig {
    pub shift: u8,
    pub sleep: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Config {
    memory_mib: u32,
    cpus: u16,
    ssh: SshConfig,
    icount: Option<IcountConfig>,
    accelerator: Accelerator,
    machine: String,
    cpu: String,
    #[serde(default)]
    socket_network: bool,
}

fn validate(config: &Config) -> Result<()> {
    ensure!(
        config.memory_mib > 0 && config.cpus > 0,
        "memory and CPU count must be positive"
    );
    ensure!(
        !config.ssh.user.is_empty()
            && config
                .ssh
                .user
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_-".contains(c)),
        "invalid SSH user"
    );
    if let Some(icount) = &config.icount {
        ensure!(
            config.accelerator == Accelerator::Tcg,
            "icount requires TCG"
        );
        ensure!(icount.shift <= 10, "icount shift must be 0..=10");
    }

    Ok(())
}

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

#[derive(Clone, Debug)]
pub struct Checkpoint {
    path: PathBuf,
}

impl AsRef<Path> for Checkpoint {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl Checkpoint {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u32,
    config: Config,
    qemu_version: Value,
    seed: bool,
    identity: bool,
}

struct Inner {
    child: Mutex<Child>,
    operations: Mutex<()>,
    config: Config,
    version: Value,
    work: RuntimeDirectory,
    network: Mutex<Option<crate::network::socket::SocketAdapter>>,
}

/// Owns one VM independently of the caller's stack. Drop kills a still-running
/// child as a fallback; call shutdown/kill to await and reap termination.
pub struct Qemu {
    inner: Arc<Inner>,
}

impl Qemu {
    pub fn builder() -> QemuBuilder {
        QemuBuilder::default()
    }

    pub fn ssh_port(&self) -> u16 {
        self.inner.config.ssh.port
    }

    pub fn runtime_path(&self) -> &Path {
        self.inner.work.path()
    }

    /// Wait for guest SSH without changing guest configuration.
    pub async fn wait_until_ready(&self, duration: Duration) -> Result<()> {
        timeout(duration, async {
            loop {
                if let Some(status) = self.inner.child.lock().await.try_wait()? {
                    bail!("QEMU exited: {status}");
                }

                if let Ok(out) = self.exec("true").await
                    && out.success()
                {
                    return Ok(());
                }

                sleep(Duration::from_secs(1)).await;
            }
        })
        .await
        .context("guest SSH readiness timed out")?
    }

    pub async fn exec(&self, command: impl AsRef<str>) -> Result<CommandOutput> {
        self.exec_with_input(command, &[], None).await
    }

    /// Send stdin while draining output. Timeout stops SSH, but may leave the guest process running.
    pub async fn exec_with_input(
        &self,
        command: impl AsRef<str>,
        input: &[u8],
        duration: Option<Duration>,
    ) -> Result<CommandOutput> {
        let _operation = self.inner.operations.lock().await;
        let mut cmd = self.ssh_command("ssh");
        cmd.arg(format!("{}@127.0.0.1", self.inner.config.ssh.user))
            .arg(command.as_ref())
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

    /// Copy a host file to an absolute guest path using OpenSSH scp.
    pub async fn scp_to(
        &self,
        source: impl AsRef<Path>,
        destination: impl AsRef<Path>,
    ) -> Result<()> {
        let _operation = self.inner.operations.lock().await;
        let source = tokio::fs::canonicalize(source).await?;
        let destination = destination.as_ref();
        ensure!(
            destination.is_absolute(),
            "SCP destination must be absolute"
        );
        let destination = destination
            .to_str()
            .context("SCP destination must be UTF-8")?;
        let mut cmd = self.ssh_command("scp");
        cmd.arg("--").arg(source).arg(format!(
            "{}@127.0.0.1:{destination}",
            self.inner.config.ssh.user
        ));

        checked(&mut cmd).await.context("Copy file to guest")
    }

    fn ssh_command(&self, program: &str) -> Command {
        let cfg = &self.inner.config.ssh;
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
        .arg(format!(
            "UserKnownHostsFile={}",
            self.runtime_path().join("known_hosts").display()
        ))
        .arg("-o")
        .arg(format!("Port={}", cfg.port));
        if let Some(key) = &cfg.identity_file {
            cmd.arg("-i").arg(key);
        }

        cmd.kill_on_drop(true);

        cmd
    }

    /// Pauses during capture; the source resumes even if checkpoint creation fails.
    /// Cancellation detaches the operation so capture/resume can finish safely.
    pub async fn persist(&self, path: impl AsRef<Path>) -> Result<Checkpoint> {
        let vm = Self {
            inner: self.inner.clone(),
        };
        let path = path.as_ref().to_path_buf();
        tokio::spawn(async move { vm.capture(path, false).await }).await?
    }

    /// Commits a checkpoint then kills/reaps this process without resuming it.
    pub async fn hibernate(self, path: impl AsRef<Path>) -> Result<Checkpoint> {
        let path = path.as_ref().to_path_buf();
        tokio::spawn(async move { self.capture(path, true).await }).await?
    }

    async fn capture(&self, path: PathBuf, destroy: bool) -> Result<Checkpoint> {
        ensure!(
            !self.inner.config.socket_network || destroy,
            "Socket network sessions cannot be cloned; use hibernate"
        );
        let _operation = self.inner.operations.lock().await;

        ensure!(!path.exists(), "checkpoint destination already exists");
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        tokio::fs::create_dir_all(parent).await?;

        let parent = tokio::fs::canonicalize(parent).await?;
        let path = parent.join(path.file_name().context("checkpoint needs a filename")?);
        let staging = tempfile::Builder::new()
            .prefix(".vmckpt-")
            .tempdir_in(&parent)?;
        self.qmp("stop", json!({})).await?;

        let saved: Result<()> = async {
            let uri = format!(
                "exec:cat > {} && touch {}",
                shell_path(&staging.path().join("memory.bin"))?,
                shell_path(&staging.path().join("memory.done"))?
            );
            self.qmp("migrate", json!({ "uri": uri })).await?;

            timeout(OP_TIMEOUT, async {
                loop {
                    let status = self.qmp("query-migrate", json!({})).await?;

                    match status["status"].as_str() {
                        Some("completed") => break Ok::<_, anyhow::Error>(()),
                        Some("failed" | "cancelled") => bail!("migration failed: {status}"),
                        _ => sleep(Duration::from_millis(50)).await,
                    }
                }
            })
            .await
            .context("checkpoint migration timeout")??;

            timeout(OP_TIMEOUT, async {
                while !staging.path().join("memory.done").exists() {
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .context("migration writer did not finish")?;

            // Completed outgoing migration flushes/inactivates block devices.
            // Keep CPUs stopped until the disk and device state are both captured.
            copy_sync(
                self.runtime_path().join("disk.qcow2"),
                staging.path().join("disk.qcow2"),
            )
            .await?;

            let seed = self.runtime_path().join("seed.img").exists();
            if seed {
                copy_sync(
                    self.runtime_path().join("seed.img"),
                    staging.path().join("seed.img"),
                )
                .await?;
            }

            let mut config = self.inner.config.clone();
            let identity = config.ssh.identity_file.is_some();
            if let Some(key) = config.ssh.identity_file.take() {
                copy_sync(key, staging.path().join("identity")).await?;
                tokio::fs::set_permissions(
                    staging.path().join("identity"),
                    std::os::unix::fs::PermissionsExt::from_mode(0o600),
                )
                .await?;
            }

            let manifest = Manifest {
                version: 1,
                config,
                qemu_version: self.inner.version.clone(),
                seed,
                identity,
            };
            sync_file(staging.path().join("memory.bin")).await?;
            tokio::fs::write(
                staging.path().join("manifest.json"),
                serde_json::to_vec_pretty(&manifest)?,
            )
            .await?;

            sync_file(staging.path().join("manifest.json")).await?;
            sync_file(staging.path()).await?;
            ensure!(!path.exists(), "checkpoint destination already exists");
            publish(staging.path(), &path)?;

            sync_file(&parent).await?;
            Ok(())
        }
        .await;

        if saved.is_err() {
            self.qmp("migrate_cancel", json!({})).await?;

            // Cancellation is asynchronous: do not restart CPUs while the old
            // migration job is still capturing memory or changing disk state.
            timeout(OP_TIMEOUT, async {
                loop {
                    let state = self.qmp("query-migrate", json!({})).await?;

                    match state["status"].as_str() {
                        None | Some("none" | "cancelled" | "failed" | "completed") => {
                            return Ok::<_, anyhow::Error>(());
                        }
                        _ => sleep(Duration::from_millis(50)).await,
                    }
                }
            })
            .await
            .context("migration cancellation did not finish")??;
        }

        if destroy && saved.is_ok() {
            self.terminate().await?;
        } else {
            self.qmp("cont", json!({}))
                .await
                .context("failed to resume source after checkpoint attempt")?;
        }

        saved?;

        Ok(Checkpoint { path })
    }

    /// Restore into a new manager-owned runtime directory; the parent must exist.
    pub async fn restore(
        checkpoint: impl AsRef<Path>,
        work_dir: impl AsRef<Path>,
        attachment: Option<crate::network::NetworkAttachment>,
    ) -> Result<Self> {
        let path = tokio::fs::canonicalize(checkpoint).await?;

        let mut manifest: Manifest =
            serde_json::from_slice(&tokio::fs::read(path.join("manifest.json")).await?)?;
        ensure!(manifest.version == 1, "unsupported checkpoint format");
        ensure!(
            manifest.config.socket_network == attachment.is_some(),
            "Checkpoint network attachment does not match; socket checkpoints require an attachment"
        );
        let work = RuntimeDirectory::create(work_dir.as_ref())?;
        copy_sync(path.join("disk.qcow2"), work.path().join("disk.qcow2")).await?;

        if manifest.seed {
            copy_sync(path.join("seed.img"), work.path().join("seed.img")).await?;
        }
        manifest.config.ssh.port = 0;
        if manifest.identity {
            let key = work.path().join("identity");
            copy_sync(path.join("identity"), &key).await?;
            manifest.config.ssh.identity_file = Some(key);
        }

        let vm = launch(
            manifest.config,
            work,
            Some(&manifest.qemu_version),
            attachment,
        )
        .await?;
        let uri = format!("exec:cat {}", shell_path(&path.join("memory.bin"))?);
        vm.qmp("migrate-incoming", json!({ "uri": uri })).await?;

        timeout(OP_TIMEOUT, async {
            loop {
                let s = vm.qmp("query-status", json!({})).await?;

                match s["status"].as_str() {
                    Some("paused" | "running") => return Ok::<_, anyhow::Error>(()),
                    Some("internal-error" | "io-error" | "shutdown") => {
                        bail!("restore failed: {s}")
                    }
                    _ => sleep(Duration::from_millis(50)).await,
                }
            }
        })
        .await
        .context("restore timed out")??;
        vm.qmp("cont", json!({})).await?;

        Ok(vm)
    }

    pub async fn shutdown(self) -> Result<()> {
        let _operation = self.inner.operations.lock().await;

        self.qmp("cont", json!({})).await?;
        self.qmp("system_powerdown", json!({})).await?;

        let mut child = self.inner.child.lock().await;
        let status = timeout(Duration::from_secs(90), child.wait()).await;
        self.close_network().await?;
        match status {
            Ok(status) => {
                ensure!(status?.success(), "QEMU exited unsuccessfully");
                Ok(())
            }
            Err(_) => {
                child.kill().await?;
                bail!("guest shutdown timed out; QEMU was killed")
            }
        }
    }

    pub async fn kill(self) -> Result<()> {
        let _operation = self.inner.operations.lock().await;

        self.terminate().await
    }

    async fn terminate(&self) -> Result<()> {
        self.inner
            .child
            .lock()
            .await
            .kill()
            .await
            .context("kill QEMU")?;
        self.close_network().await
    }

    async fn close_network(&self) -> Result<()> {
        if let Some(adapter) = self.inner.network.lock().await.take() {
            adapter.close().await?;
        }

        Ok(())
    }

    /// Guest CLOCK_MONOTONIC, sampled through Python/SSH. This follows the guest's
    /// simulated clock with icount, not a direct QEMU_CLOCK_VIRTUAL reading.
    pub async fn virtual_time(&self) -> Result<Duration> {
        ensure!(
            self.inner.config.icount.is_some(),
            "virtual_time requires icount"
        );
        let out = self
            .exec("python3 -c 'import time; print(time.clock_gettime_ns(time.CLOCK_MONOTONIC))'")
            .await?;
        ensure!(out.success(), "guest clock query failed: {}", out.stderr);
        Ok(Duration::from_nanos(out.stdout.trim().parse()?))
    }

    async fn qmp(&self, name: &str, args: Value) -> Result<Value> {
        timeout(
            Duration::from_secs(30),
            qmp_request(self.runtime_path().join("qmp.sock"), name, args),
        )
        .await
        .context("QMP timeout")?
    }
}

async fn launch(
    mut config: Config,
    work: RuntimeDirectory,
    restore_version: Option<&Value>,
    attachment: Option<crate::network::NetworkAttachment>,
) -> Result<Qemu> {
    validate(&config)?;
    if config.ssh.port == 0 {
        config.ssh.port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
    }

    if let Some(key) = &config.ssh.identity_file {
        config.ssh.identity_file = Some(tokio::fs::canonicalize(key).await?);
    }

    let mut cmd = Command::new("qemu-system-x86_64");

    cmd.current_dir(work.path())
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(work.path().join("qemu.log"))?)
        .args([
            "-machine",
            &config.machine,
            "-cpu",
            &config.cpu,
            "-accel",
            config.accelerator.as_str(),
        ])
        .args([
            "-m",
            &config.memory_mib.to_string(),
            "-smp",
            &config.cpus.to_string(),
        ])
        .args(["-drive", "file=disk.qcow2,format=qcow2,if=virtio"])
        .args([
            "-display",
            "none",
            "-monitor",
            "none",
            "-serial",
            "file:serial.log",
            "-qmp",
            "unix:qmp.sock,server=on,wait=off",
        ]);
    network::configure(&mut cmd, config.ssh.port);
    let adapter = if let Some(attachment) = attachment {
        let (socket, adapter) = crate::network::socket::SocketAdapter::start(attachment)?;
        network::socket(&mut cmd, socket);
        Some(adapter)
    } else {
        None
    };

    if work.path().join("seed.img").exists() {
        cmd.args(["-drive", "file=seed.img,format=raw,if=virtio,readonly=on"]);
    }

    if let Some(icount) = &config.icount {
        cmd.args(["-rtc", "clock=vm"]);
        cmd.args([
            "-icount",
            &format!(
                "shift={},sleep={}",
                icount.shift,
                if icount.sleep { "on" } else { "off" }
            ),
        ]);
    }

    if restore_version.is_some() {
        cmd.args(["-incoming", "defer", "-S"]);
    }

    let mut child = cmd.spawn().context("launch qemu-system-x86_64")?;
    drop(cmd);

    let deadline = Instant::now() + Duration::from_secs(15);
    let version = loop {
        if let Some(status) = child.try_wait()? {
            bail!(
                "QEMU exited {status}: {}",
                tokio::fs::read_to_string(work.path().join("qemu.log")).await?
            );
        }

        if let Ok(Ok(v)) = timeout(
            Duration::from_secs(1),
            qmp_request(work.path().join("qmp.sock"), "query-version", json!({})),
        )
        .await
        {
            break v;
        }
        ensure!(Instant::now() < deadline, "QMP startup timed out");
        sleep(Duration::from_millis(50)).await;
    };
    if let Some(expected) = restore_version {
        ensure!(
            &version == expected,
            "checkpoint requires matching QEMU version: {expected}, got {version}"
        );
    }

    Ok(Qemu {
        inner: Arc::new(Inner {
            child: Mutex::new(child),
            operations: Mutex::new(()),
            config,
            version,
            work,
            network: Mutex::new(adapter),
        }),
    })
}

async fn qmp_request(path: PathBuf, command: &str, arguments: Value) -> Result<Value> {
    let connection = UnixStream::connect(path).await?;

    let (reader, mut writer) = connection.into_split();
    let mut lines = BufReader::new(reader).lines();
    let greeting: Value =
        serde_json::from_str(&lines.next_line().await?.context("QMP greeting missing")?)?;
    ensure!(greeting.get("QMP").is_some(), "invalid QMP greeting");
    let mut answer = Value::Null;
    for (id, name, args) in [(0, "qmp_capabilities", json!({})), (1, command, arguments)] {
        let mut bytes =
            serde_json::to_vec(&json!({ "execute": name, "arguments": args, "id": id }))?;
        bytes.push(b'\n');
        writer.write_all(&bytes).await?;
        loop {
            let line = lines.next_line().await?.context("QMP disconnected")?;

            let value: Value = serde_json::from_str(&line)?;
            if value["id"] == id {
                if let Some(error) = value.get("error") {
                    bail!("QMP {name}: {error}");
                }
                answer = value.get("return").context("QMP return missing")?.clone();
                break;
            }
        }
    }

    Ok(answer)
}

struct RuntimeDirectory {
    path: PathBuf,
}

impl RuntimeDirectory {
    fn path(&self) -> &Path {
        &self.path
    }

    fn create(path: &Path) -> Result<Self> {
        std::fs::create_dir(path)?;

        Ok(Self {
            path: std::fs::canonicalize(path)?,
        })
    }
}

fn shell_path(path: &Path) -> Result<String> {
    let text = path
        .to_str()
        .context("QEMU migration requires UTF-8 paths")?;

    Ok(format!("'{}'", text.replace('\'', "'\\''")))
}

async fn checked(cmd: &mut Command) -> Result<()> {
    let out = timeout(OP_TIMEOUT, cmd.kill_on_drop(true).output())
        .await
        .context("host command timed out")??;
    ensure!(
        out.status.success(),
        "host command failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

// Linux renameat2 prevents replacing a destination created by another writer.
fn publish(source: &Path, destination: &Path) -> Result<()> {
    rustix::fs::renameat_with(
        rustix::fs::CWD,
        source,
        rustix::fs::CWD,
        destination,
        rustix::fs::RenameFlags::NOREPLACE,
    )
    .context("publish checkpoint/image without overwriting")?;

    Ok(())
}
