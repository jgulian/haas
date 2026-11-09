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

use serde_json::json;
use tokio::{
    process::{Child, Command},
    sync::Mutex,
};

use self::{
    api::{Api, VmState},
    image::Image,
};
use super::{
    Domain, DomainFault, DomainSpecification, Fault,
    capabilities::{Capabilities, Capability},
    channel::{Channels, unix},
    set_clock,
    shell::ConsoleShell,
    socket_pair,
};

const GUEST_CID: u32 = 3;

const GUEST_LOG: &str = "/dev/null";

pub(crate) struct FirecrackerVm {
    child: Child,
    api: Api,
    _channels: Channels,
    shell: Arc<Mutex<ConsoleShell>>,
    capabilities: Capabilities,
    directory: PathBuf,
    saves: u64,
}

pub(crate) struct FirecrackerSpecification {
    image: PathBuf,
    at: Option<SystemTime>,
    channels: Vec<String>,
}

pub(crate) struct FirecrackerSave {
    snapshot: PathBuf,
    memory: PathBuf,
}

impl FirecrackerSpecification {
    pub(crate) fn new(image: PathBuf) -> FirecrackerSpecification {
        FirecrackerSpecification {
            image,
            at: None,
            channels: Vec::new(),
        }
    }
}

impl DomainSpecification for FirecrackerSpecification {
    fn set_time(&mut self, at: SystemTime) {
        self.at = Some(at);
    }

    fn add_channel(&mut self, name: &str) {
        assert!(
            !self.channels.iter().any(|channel| channel == name),
            "A channel is recorded once"
        );
        self.channels.push(name.to_owned());
    }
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
    type State = FirecrackerSave;

    async fn boot(
        mut specification: FirecrackerSpecification,
        mut capabilities: Capabilities,
        directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        capabilities.setup(&mut specification);
        let at = specification
            .at
            .expect("A specification's time is set before boot");
        let image = Image::open(&specification.image);
        let socket = directory.join("firecracker.socket");
        let config = directory.join("firecracker.json");
        let log = directory.join("firecracker.log");
        let vsock = directory.join("vsock.socket");
        let connections = unix::listen(&directory.join(format!("vsock.socket_{GUEST_CID}")))
            .map_err(Fault::Haas)?;
        let channels = Channels::start(connections);
        let mut json = image.config();
        json["vsock"] = json!({ "guest_cid": GUEST_CID, "uds_path": vsock });
        let json = serde_json::to_vec(&json).expect("A config is JSON");
        tokio::fs::write(&config, json)
            .await
            .map_err(|error| Fault::Haas(DomainFault(format!("{}: {error}", config.display()))))?;
        let stderr = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .map_err(|error| Fault::Haas(DomainFault(format!("{}: {error}", log.display()))))?;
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
            .map_err(|error| {
                Fault::Haas(DomainFault(format!(
                    "firecracker: Spawning failed: {error}"
                )))
            })?;
        let mut shell = ConsoleShell::start(console).await.map_err(Fault::Guest)?;
        set_clock(&mut shell, at).await.map_err(Fault::Guest)?;
        Channels::install(&mut shell).await.map_err(Fault::Guest)?;
        capabilities
            .start(&channels, &specification.channels, &mut shell, GUEST_LOG)
            .await
            .map_err(Fault::Guest)?;

        Ok(FirecrackerVm {
            child,
            api: Api::new(&socket),
            _channels: channels,
            shell: Arc::new(Mutex::new(shell)),
            capabilities,
            directory: directory.to_path_buf(),
            saves: 0,
        })
    }

    async fn restore(
        _specification: FirecrackerSpecification,
        _capabilities: Capabilities,
        _state: &FirecrackerSave,
        _directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        unimplemented!("Restoring a Firecracker VM")
    }

    async fn checkpoint_and_pause(&mut self) -> Result<FirecrackerSave, Fault> {
        unimplemented!("Checkpointing a Firecracker VM")
    }

    async fn resume(&mut self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("Resuming a Firecracker VM")
    }

    fn get_capability<C: Capability>(&self) -> Option<&C> {
        self.capabilities.get()
    }

    async fn kill(mut self) {
        self.child.kill().await.expect("Firecracker can be killed");
    }
}
