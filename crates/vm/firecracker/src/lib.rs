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
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::{
    io::{self, Join},
    net::unix::pipe::{self, Receiver, Sender},
    process::{Child, Command},
    sync::Mutex,
};

use self::{
    api::{Api, VmState},
    image::Image,
    unix_socket::UnixSocketListener,
};
use channel::{Channels, ChannelsState};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use disk::Drive;
use domain::capabilities::list::{Capabilities, CapabilitiesSave};
use domain::capabilities::{Capability, SetupKind};
use domain::shell::ConsoleShell;
use domain::{
    Domain, DomainControl, DomainDrive, DomainMetadata, DomainSave, DomainSpecification,
    DomainState, Fault,
};
use file_store::FileStore;

const GUEST_CID: u32 = 3;

const GUEST_LOG: &str = "/dev/null";

const FIRECRACKER_LOG: &str = "firecracker.log";

const API_SOCKET: &str = "firecracker.socket";

const DISK: &str = "rootfs.ext4";

const VSOCK: &str = "vsock.socket";

pub struct FirecrackerVm {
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
    shell: Arc<Mutex<ConsoleShell<Join<Receiver, Sender>>>>,
    guest_connections: UnixSocketListener,
}

#[derive(Serialize, Deserialize)]
pub struct FirecrackerCheckpointState {
    paused_at: SystemTime,
    capabilities: CapabilitiesSave,
    channels: ChannelsState,
}

#[derive(Clone)]
pub struct FirecrackerSpecification {
    image: PathBuf,
    channels: Vec<String>,
}

impl FirecrackerSpecification {
    pub fn new(image: PathBuf) -> FirecrackerSpecification {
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

impl DomainSave for FirecrackerCheckpointState {
    fn system_time(&self) -> SystemTime {
        self.paused_at
    }
}

#[derive(Clone)]
pub struct FirecrackerControl {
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
    type State = FirecrackerCheckpointState;

    /// A copy of the image's disk, not yet booted.
    async fn create(
        mut specification: FirecrackerSpecification,
        mut capabilities: Capabilities,
        directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        let disk = directory.join(DISK);
        let mut drive = Drive::new(disk.clone());
        let (source, target) = (Image::open(&specification.image).rootfs, disk.clone());
        tokio::task::spawn_blocking(move || disk::copy_file(&source, &target))
            .await
            .expect("Filling a disk doesn't panic")?;

        capabilities.setup(SetupKind::Startup(&mut drive), &mut specification)?;
        Channels::setup(&mut drive)?;
        let control = FirecrackerControl {
            channels: Arc::new(Channels::new(specification.channels, None)),
            drive,
        };
        capabilities.attach(None, &control);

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
        mut specification: FirecrackerSpecification,
        mut capabilities: Capabilities,
        state: &FirecrackerCheckpointState,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        let disk = directory.join(DISK);
        let snapshot = directory.join("snapshot");
        let memory = directory.join("memory");
        for (name, path) in [
            ("disk", &disk),
            ("snapshot", &snapshot),
            ("memory", &memory),
        ] {
            let key = format!("{remote_checkpoint_root}/{name}");
            file_store
                .fetch(&key, path)
                .await
                .map_err(|_| Fault::Domain("File store: Fetching a save's file failed"))?;
        }

        capabilities.setup(SetupKind::Recover(&state.capabilities), &mut specification)?;
        let control = FirecrackerControl {
            channels: Arc::new(Channels::new(
                specification.channels,
                Some(state.channels.clone()),
            )),
            drive: Drive::new(disk.clone()),
        };
        capabilities.attach(Some(&state.capabilities), &control);
        control.drive.set_online(true);

        let (guest_connections, streams) =
            UnixSocketListener::listen(&directory.join(format!("{VSOCK}_{GUEST_CID}")))?;
        control.channels.connect(streams);
        let (child, console) = start_firecracker(directory, None)?;
        api::wait_until_started(&directory.join(FIRECRACKER_LOG)).await;
        let api = Api::new(&directory.join(API_SOCKET));
        api.load_snapshot(&snapshot, &memory).await?;
        for path in [snapshot, memory] {
            tokio::fs::remove_file(&path)
                .await
                .map_err(|_| Fault::Domain("firecracker: Removing a snapshot file failed"))?;
        }

        Ok(FirecrackerVm {
            control,
            capabilities,
            image: specification.image,
            disk,
            directory: directory.to_path_buf(),
            state: Mutex::new(FirecrackerState::Running(RunningFirecracker {
                child,
                api,
                shell: Arc::new(Mutex::new(ConsoleShell::attach(console))),
                guest_connections,
            })),
        })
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
        let config = directory.join("firecracker.json");
        let (guest_connections, streams) =
            UnixSocketListener::listen(&directory.join(format!("{VSOCK}_{GUEST_CID}")))?;
        self.control.channels.connect(streams);
        let mut json = image.config(Path::new(DISK));
        json["vsock"] = json!({ "guest_cid": GUEST_CID, "uds_path": VSOCK });
        let json = serde_json::to_vec(&json).expect("A config is JSON");
        tokio::fs::write(&config, json)
            .await
            .map_err(|_| Fault::Domain("firecracker: Writing the config failed"))?;
        let (child, console) = start_firecracker(directory, Some(&config))?;
        let mut shell = ConsoleShell::start(console).await?;
        domain::set_clock(&mut shell, at).await?;
        self.control.channels.start(&mut shell, GUEST_LOG).await?;
        self.capabilities.start(&mut shell, GUEST_LOG).await?;

        *state = FirecrackerState::Running(RunningFirecracker {
            child,
            api: Api::new(&directory.join(API_SOCKET)),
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
    ) -> Result<FirecrackerCheckpointState, Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();

        let channels = self.control.channels.checkpoint_and_pause().await?;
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

        Ok(FirecrackerCheckpointState {
            paused_at,
            capabilities: self.capabilities.save(),
            channels,
        })
    }

    /// Resumes the paused VM, with the guest's clock set to `at`.
    async fn resume(&self, at: SystemTime) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();
        running.guest_connections.end_connections();
        running.api.set_state(VmState::Resumed).await?;
        self.control.channels.resume();

        let mut shell = running.shell.lock().await;

        domain::set_clock(&mut *shell, at).await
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

fn start_firecracker(
    directory: &Path,
    config: Option<&Path>,
) -> Result<(Child, Join<Receiver, Sender>), Fault> {
    let log = directory.join(FIRECRACKER_LOG);
    let stderr = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log)
        .map_err(|_| Fault::Domain("firecracker: Opening the log failed"))?;
    let (input, firecrackers_input) = pipe::pipe().expect("A pipe can be made");
    let (firecrackers_output, output) = pipe::pipe().expect("A pipe can be made");
    let firecrackers_input = firecrackers_input
        .into_blocking_fd()
        .expect("A pipe's end can be handed on");
    let firecrackers_output = firecrackers_output
        .into_blocking_fd()
        .expect("A pipe's end can be handed on");
    let mut firecracker = Command::new("firecracker");
    firecracker
        .current_dir(directory)
        .arg("--api-sock")
        .arg(directory.join(API_SOCKET))
        .arg("--log-path")
        .arg(&log);
    if let Some(config) = config {
        firecracker.arg("--config-file").arg(config);
    }
    let child = firecracker
        .stdin(Stdio::from(firecrackers_input))
        .stdout(Stdio::from(firecrackers_output))
        .stderr(stderr)
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| Fault::Domain("firecracker: Spawning failed"))?;

    Ok((child, io::join(output, input)))
}
