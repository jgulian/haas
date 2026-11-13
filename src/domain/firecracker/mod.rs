#[cfg(test)]
mod tests;

mod api;
mod image;
mod unix_socket;

use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::SystemTime,
};

use rmpv::Value;
use serde_json::json;
use tokio::{
    process::{Child, Command},
    sync::Mutex,
};

use self::{
    api::{Api, VmState},
    image::Image,
    unix_socket::UnixSocketListener,
};
use super::{
    Domain, DomainControl, DomainDrive, DomainMetadata, DomainSpecification, DomainState, Fault,
    capabilities::{Capabilities, Capability},
    channel::Channels,
    disk::{Drive, copy_file},
    set_clock,
    shell::ConsoleShell,
    socket_pair,
};
use crate::{
    storage::file_store::FileStore,
    util::checkpoint_queue::{CheckpointedReceiver, CheckpointedSender},
};

const GUEST_CID: u32 = 3;

const GUEST_LOG: &str = "/dev/null";

const FIRECRACKER_LOG: &str = "firecracker.log";

const WORKSPACE_OWNER: u32 = 0;

pub(crate) struct FirecrackerVm {
    control: FirecrackerControl,
    capabilities: Capabilities,
    image: PathBuf,
    disk: PathBuf,
    directory: PathBuf,
    state: Mutex<FirecrackerState>,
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
    guest_connections: UnixSocketListener,
}

#[derive(Clone)]
pub(crate) struct FirecrackerSpecification {
    image: PathBuf,
    channels: Vec<String>,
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
    type State = SystemTime;

    /// A copy of the image's disk, with an empty /workspace, not yet booted.
    async fn create(
        mut specification: FirecrackerSpecification,
        mut capabilities: Capabilities,
        directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        let disk = directory.join("rootfs.ext4");
        let mut drive = Drive::new(disk.clone());
        let filling = drive.clone();
        let (source, target) = (Image::open(&specification.image).rootfs, disk.clone());
        tokio::task::spawn_blocking(move || {
            copy_file(&source, &target)?;
            filling.add_workspace(None, WORKSPACE_OWNER, WORKSPACE_OWNER)
        })
        .await
        .expect("Filling a disk doesn't panic")?;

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
            state: Mutex::new(FirecrackerState::Created),
        })
    }

    async fn restore(
        _specification: FirecrackerSpecification,
        _capabilities: Capabilities,
        _state: &SystemTime,
        _directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        unimplemented!("Restoring a Firecracker VM")
    }

    async fn boot(&self, at: SystemTime) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        match *state {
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
        let log = directory.join(FIRECRACKER_LOG);
        let vsock = directory.join("vsock.socket");
        let (guest_connections, streams) =
            UnixSocketListener::listen(&directory.join(format!("vsock.socket_{GUEST_CID}")))?;
        self.control.channels.connect(streams);
        let mut json = image.config(&self.disk);
        json["vsock"] = json!({ "guest_cid": GUEST_CID, "uds_path": vsock });
        let json = serde_json::to_vec(&json).expect("A config is JSON");
        tokio::fs::write(&config, json)
            .await
            .map_err(|_| Fault::Domain("firecracker: Writing the config failed"))?;
        let stderr = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .map_err(|_| Fault::Domain("firecracker: Opening the log failed"))?;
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
            .map_err(|_| Fault::Domain("firecracker: Spawning failed"))?;
        let mut shell = ConsoleShell::start(console).await?;
        set_clock(&mut shell, at).await?;
        self.control.channels.start(&mut shell, GUEST_LOG).await?;
        self.capabilities.start(&mut shell, GUEST_LOG).await?;

        *state = FirecrackerState::Running(RunningFirecracker {
            child,
            api: Api::new(&socket),
            shell: Arc::new(Mutex::new(shell)),
            guest_connections,
        });

        Ok(())
    }

    /// Reboots the guest, which ends Firecracker, and waits for it to exit.
    async fn shutdown(&self) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();
        running.api.send_ctrl_alt_del().await?;
        running
            .child
            .wait()
            .await
            .map_err(|_| Fault::Domain("firecracker: Waiting failed"))?;

        *state = FirecrackerState::ShutDown;
        self.control.drive.set_online(false);

        Ok(())
    }

    /// Pauses the VM, puts its save's files in `file_store` under `remote_checkpoint_root`, and
    /// returns when it paused. The VM stays paused until `resume`.
    async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<SystemTime, Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();

        running.api.set_state(VmState::Paused).await?;
        let paused_at = SystemTime::now();
        let snapshot = self.directory.join("snapshot");
        let memory = self.directory.join("memory");
        running.api.create_snapshot(&snapshot, &memory).await?;

        let saved = [
            ("disk", self.disk.clone()),
            ("snapshot", snapshot.clone()),
            ("memory", memory.clone()),
            (FIRECRACKER_LOG, self.directory.join(FIRECRACKER_LOG)),
        ];
        for (name, path) in saved {
            let key = format!("{remote_checkpoint_root}/{name}");
            file_store
                .put(&key, &path)
                .await
                .map_err(|_| Fault::Domain("File store: Putting a save's file failed"))?;
        }
        for path in [snapshot, memory] {
            tokio::fs::remove_file(&path)
                .await
                .map_err(|_| Fault::Domain("firecracker: Removing a snapshot file failed"))?;
        }

        Ok(paused_at)
    }

    /// Resumes the paused VM, with the guest's clock set to `at`.
    async fn resume(&self, at: SystemTime) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();
        running.guest_connections.end_connections();
        running.api.set_state(VmState::Resumed).await?;

        let mut shell = running.shell.lock().await;

        set_clock(&mut *shell, at).await
    }

    async fn metadata(&self) -> Result<DomainMetadata, Fault> {
        let state = self.state.lock().await;
        let FirecrackerState::Running(running) = &*state else {
            return Ok(DomainMetadata {
                state: DomainState { paused: false },
            });
        };
        let info = running.api.instance_info().await?;

        Ok(DomainMetadata {
            state: DomainState {
                paused: info.state == "Paused",
            },
        })
    }

    fn control(&mut self) -> &mut FirecrackerControl {
        &mut self.control
    }

    fn get_capability<C: Capability>(&self) -> Option<&C> {
        self.capabilities.get()
    }

    async fn kill(self) {
        if let FirecrackerState::Running(mut running) = self.state.into_inner() {
            running
                .child
                .kill()
                .await
                .expect("Firecracker can be killed");
        }
    }
}
