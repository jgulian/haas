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
    Domain, DomainControl, DomainDrive, DomainFault, DomainSpecification, Fault,
    capabilities::{Capabilities, Capability},
    channel::{Channels, CheckpointedReceiver, CheckpointedSender, unix},
    disk::{Drive, copy_file},
    set_clock,
    shell::ConsoleShell,
    socket_pair,
};

const GUEST_CID: u32 = 3;

const GUEST_LOG: &str = "/dev/null";

pub(crate) struct FirecrackerVm {
    control: FirecrackerControl,
    capabilities: Capabilities,
    image: PathBuf,
    disk: PathBuf,
    directory: PathBuf,
    saves: u64,
    state: FirecrackerState,
}

enum FirecrackerState {
    Created,
    Running(RunningFirecracker),
    ShutDown,
}

struct RunningFirecracker {
    child: Child,
    api: Api,
    shell: Arc<Mutex<ConsoleShell>>,
}

pub(crate) struct FirecrackerSpecification {
    image: PathBuf,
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
            channels: Vec::new(),
        }
    }
}

impl DomainSpecification for FirecrackerSpecification {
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

        let running = self.state.running();
        running
            .api
            .set_state(VmState::Paused)
            .await
            .map_err(Fault::Haas)?;
        running
            .api
            .create_snapshot(&save.snapshot, &save.memory)
            .await
            .map_err(Fault::Haas)?;

        Ok(save)
    }

    async fn resume(&mut self, at: SystemTime) -> Result<(), Fault> {
        let running = self.state.running();
        running
            .api
            .set_state(VmState::Resumed)
            .await
            .map_err(Fault::Haas)?;

        let mut shell = running.shell.lock().await;

        set_clock(&mut *shell, at).await.map_err(Fault::Guest)
    }
}

impl FirecrackerState {
    fn running(&mut self) -> &mut RunningFirecracker {
        let FirecrackerState::Running(running) = self else {
            panic!("A Firecracker VM is running for this");
        };

        running
    }
}

#[derive(Clone)]
pub(crate) struct FirecrackerControl {
    channels: Arc<Channels>,
    drive: Drive,
}

impl DomainControl for FirecrackerControl {
    fn connect_channel(
        &self,
        name: &str,
    ) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>) {
        self.channels.open(name)
    }

    fn drive(&mut self) -> Option<&mut dyn DomainDrive> {
        if self.drive.is_online() {
            return None;
        }

        Some(&mut self.drive)
    }
}

impl Domain for FirecrackerVm {
    type Specification = FirecrackerSpecification;
    type Control = FirecrackerControl;
    type State = FirecrackerSave;

    async fn create(
        mut specification: FirecrackerSpecification,
        mut capabilities: Capabilities,
        directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        let disk = directory.join("rootfs.ext4");
        let (source, target) = (Image::open(&specification.image).rootfs, disk.clone());
        tokio::task::spawn_blocking(move || copy_file(&source, &target))
            .await
            .expect("Copying a file doesn't panic")
            .map_err(Fault::Haas)?;

        let mut drive = Drive::new(disk.clone());
        capabilities.setup(&mut specification, &mut drive)?;
        let control = FirecrackerControl {
            channels: Arc::new(Channels::new(specification.channels)),
            drive,
        };
        capabilities.attach(&control);

        Ok(FirecrackerVm {
            control,
            capabilities,
            image: specification.image,
            disk,
            directory: directory.to_path_buf(),
            saves: 0,
            state: FirecrackerState::Created,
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

    async fn boot(&mut self, at: SystemTime) -> Result<(), Fault> {
        match self.state {
            FirecrackerState::Created => {}
            FirecrackerState::Running(_) => panic!("A running Firecracker VM isn't booted"),
            FirecrackerState::ShutDown => {
                unimplemented!("Booting a Firecracker VM again after a shutdown")
            }
        }
        self.control.drive.set_online(true);
        let image = Image::open(&self.image);
        let directory = &self.directory;
        let socket = directory.join("firecracker.socket");
        let config = directory.join("firecracker.json");
        let log = directory.join("firecracker.log");
        let vsock = directory.join("vsock.socket");
        let connections = unix::listen(&directory.join(format!("vsock.socket_{GUEST_CID}")))
            .map_err(Fault::Haas)?;
        self.control.channels.route(connections);
        let mut json = image.config(&self.disk);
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
        self.capabilities
            .start(&mut shell, GUEST_LOG)
            .await
            .map_err(Fault::Guest)?;

        self.state = FirecrackerState::Running(RunningFirecracker {
            child,
            api: Api::new(&socket),
            shell: Arc::new(Mutex::new(shell)),
        });

        Ok(())
    }

    /// Reboots the guest, which ends Firecracker, and waits for it to exit.
    async fn shutdown(&mut self) -> Result<(), Fault> {
        let running = self.state.running();
        running.api.send_ctrl_alt_del().await.map_err(Fault::Haas)?;
        running.child.wait().await.map_err(|error| {
            Fault::Haas(DomainFault(format!("firecracker: Waiting failed: {error}")))
        })?;

        self.state = FirecrackerState::ShutDown;
        self.control.drive.set_online(false);

        Ok(())
    }

    async fn checkpoint_and_pause(&mut self) -> Result<FirecrackerSave, Fault> {
        unimplemented!("Checkpointing a Firecracker VM")
    }

    async fn resume(&mut self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("Resuming a Firecracker VM")
    }

    fn control(&mut self) -> &mut FirecrackerControl {
        &mut self.control
    }

    fn get_capability<C: Capability>(&self) -> Option<&C> {
        self.capabilities.get()
    }

    async fn kill(self) {
        if let FirecrackerState::Running(mut running) = self.state {
            running
                .child
                .kill()
                .await
                .expect("Firecracker can be killed");
        }
    }
}
