#[cfg(test)]
mod tests;

mod api;
mod image;

use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::SystemTime,
};

use serde_json::{Value, json};
use tokio::{
    process::{Child, Command},
    sync::Mutex,
};

use self::{
    api::{Api, VmState},
    image::Image,
};
use super::{
    Domain, Fault, HaasDomainFault,
    capabilities::{Capabilities, Capability, GuestTools},
    channel::{Channels, CheckpointedReceiver, CheckpointedSender, unix},
    network_relay::NetworkRelay,
    set_clock,
    shell::ConsoleShell,
    socket_pair,
};

const GUEST_CID: u32 = 3;

const GUEST_LOG: &str = "/dev/null";

pub(crate) struct FirecrackerVm {
    child: Child,
    api: Api,
    channels: Channels,
    shell: Arc<Mutex<ConsoleShell>>,
    capabilities: Capabilities,
    directory: PathBuf,
    saves: u64,
}

pub(crate) struct FirecrackerSpecification {
    pub(crate) image: PathBuf,
}

struct FirecrackerSave {
    snapshot: PathBuf,
    memory: PathBuf,
}

impl FirecrackerVm {
    async fn checkpoint(&mut self) -> Result<FirecrackerSave, Fault> {
        let number = self.saves;
        self.saves += 1;
        let save = FirecrackerSave {
            snapshot: self.directory.join(format!("snapshot-{number}")),
            memory: self.directory.join(format!("memory-{number}")),
        };

        self.api
            .set_state(VmState::Paused)
            .await
            .map_err(Fault::Haas)?;
        self.api
            .create_snapshot(&save.snapshot, &save.memory)
            .await
            .map_err(Fault::Haas)?;

        Ok(save)
    }

    async fn resume(&mut self, at: SystemTime) -> Result<(), Fault> {
        self.api
            .set_state(VmState::Resumed)
            .await
            .map_err(Fault::Haas)?;

        let mut shell = self.shell.lock().await;

        set_clock(&mut *shell, at).await.map_err(Fault::Guest)
    }
}

impl Domain for FirecrackerVm {
    type Specification = FirecrackerSpecification;
    type Shell = ConsoleShell;

    async fn boot(
        specification: &FirecrackerSpecification,
        directory: &Path,
        at: SystemTime,
    ) -> Result<FirecrackerVm, Fault> {
        let image = Image::open(&specification.image);
        let socket = directory.join("firecracker.socket");
        let config = directory.join("firecracker.json");
        let log = directory.join("firecracker.log");
        let vsock = directory.join("vsock.socket");
        let failed = |path: &Path| {
            let path = path.to_path_buf();
            move |error| Fault::Haas(HaasDomainFault::Files { path, error })
        };
        let connections = unix::listen(&directory.join(format!("vsock.socket_{GUEST_CID}")))
            .map_err(Fault::Haas)?;
        let channels = Channels::start(connections);
        let mut json = image.config();
        json["vsock"] = json!({ "guest_cid": GUEST_CID, "uds_path": vsock });
        let json = serde_json::to_vec(&json).expect("A config is JSON");
        tokio::fs::write(&config, json)
            .await
            .map_err(failed(&config))?;
        let stderr = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .map_err(failed(&log))?;
        let (console, firecrackers_console) = socket_pair();
        let firecrackers_input = firecrackers_console
            .try_clone()
            .expect("A socket's fd can be duplicated");
        let child = Command::new("firecracker")
            .arg("--api-sock")
            .arg(&socket)
            .arg("--config-file")
            .arg(&config)
            .arg("--log-path")
            .arg(&log)
            .stdin(Stdio::from(firecrackers_input))
            .stdout(Stdio::from(firecrackers_console))
            .stderr(stderr)
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| Fault::Haas(HaasDomainFault::Spawn(error)))?;
        let mut shell = ConsoleShell::start(console).await.map_err(Fault::Guest)?;
        set_clock(&mut shell, at).await.map_err(Fault::Guest)?;
        Channels::install(&mut shell).await.map_err(Fault::Guest)?;
        let mut capabilities = Capabilities::default();
        let (to_guest, from_guest) = channels.open(GuestTools::channel());
        capabilities.add_guest_tools(GuestTools::attach(to_guest, from_guest, None));
        let (to_guest, from_guest) = channels.open(NetworkRelay::channel());
        capabilities.add_network_relay(NetworkRelay::attach(to_guest, from_guest, None));
        capabilities
            .install(&mut shell)
            .await
            .map_err(Fault::Guest)?;
        capabilities
            .start(&mut shell, GUEST_LOG)
            .await
            .map_err(Fault::Guest)?;

        Ok(FirecrackerVm {
            child,
            api: Api::new(&socket),
            channels,
            shell: Arc::new(Mutex::new(shell)),
            capabilities,
            directory: directory.to_path_buf(),
            saves: 0,
        })
    }

    fn shell(&self) -> Arc<Mutex<ConsoleShell>> {
        self.shell.clone()
    }

    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn channel(&self, name: &str) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>) {
        self.channels.open(name)
    }

    async fn kill(mut self) {
        self.child.kill().await.expect("Firecracker can be killed");
    }
}
