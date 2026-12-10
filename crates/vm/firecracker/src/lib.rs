#[cfg(test)]
mod tests;

mod api;
mod image;
mod unix_socket;

use std::fs::OpenOptions;
use std::num::{NonZeroU16, NonZeroU32};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::{self, Join};
use tokio::net::unix::pipe::{self, Receiver, Sender};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, mpsc};

use self::api::{Api, VmState};
use self::image::Image;
use self::unix_socket::UnixSocketListener;
use disk::Drive;
use domain::shell::{ConsoleShell, GuestShell};
use domain::{Domain, DomainDrive, DomainMetadata, DomainSave, DomainState, Fault};
use file_store::FileStore;
use stream::Stream;

const GUEST_CID: u32 = 3;

const FIRECRACKER_LOG: &str = "firecracker.log";

const API_SOCKET: &str = "firecracker.socket";

const DISK: &str = "rootfs.ext4";

const VSOCK: &str = "vsock.socket";

pub struct FirecrackerVm {
    drive: Drive,
    specification: FirecrackerSpecification,
    disk: PathBuf,
    directory: PathBuf,
    state: Mutex<FirecrackerState>,
}

enum FirecrackerState {
    Running(RunningFirecracker),
    ShutDown,
}

struct RunningFirecracker {
    child: Child,
    api: Api,
    shell: Arc<Mutex<ConsoleShell<Join<Receiver, Sender>>>>,
    guest_connections: UnixSocketListener,
}

/// Whether a [`FirecrackerCheckpointState`] captured a running VM or a
/// shut-down disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum SavedFirecrackerState {
    Running,
    ShutDown,
}

#[derive(Serialize, Deserialize)]
pub struct FirecrackerCheckpointState {
    paused_at: SystemTime,
    state: SavedFirecrackerState,
}

/// What a Firecracker VM is given: the image it boots and how large it is.
#[derive(Clone)]
pub struct FirecrackerSpecification {
    image: PathBuf,
    resources: Resources,
}

impl FirecrackerSpecification {
    pub fn new(image: PathBuf, resources: Resources) -> FirecrackerSpecification {
        FirecrackerSpecification { image, resources }
    }
}

/// How large a Firecracker VM is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resources {
    /// How many virtual CPUs the VM has.
    pub cpus: NonZeroU16,
    /// How much memory the VM has, in mebibytes.
    pub memory_mib: NonZeroU32,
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

impl Domain for FirecrackerVm {
    type Specification = FirecrackerSpecification;
    type State = FirecrackerCheckpointState;

    /// A copy of the image's disk, not yet booted.
    async fn create(
        specification: FirecrackerSpecification,
        directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        let disk = directory.join(DISK);
        let drive = Drive::new(disk.clone());
        let (source, target) = (Image::open(&specification.image).rootfs, disk.clone());
        tokio::task::spawn_blocking(move || disk::copy_file(&source, &target))
            .await
            .expect("Filling a disk doesn't panic")?;

        Ok(FirecrackerVm {
            drive,
            specification,
            disk,
            directory: directory.to_path_buf(),
            state: Mutex::new(FirecrackerState::ShutDown),
        })
    }

    async fn restore(
        specification: FirecrackerSpecification,
        state: &FirecrackerCheckpointState,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        directory: &Path,
    ) -> Result<(FirecrackerVm, Option<mpsc::Receiver<Stream>>), Fault> {
        let disk = directory.join(DISK);
        let disk_key = format!("{remote_checkpoint_root}/disk");
        file_store
            .fetch(&disk_key, &disk)
            .await
            .map_err(|_| Fault::Domain("File store: Fetching a save's file failed"))?;
        let drive = Drive::new(disk.clone());

        if state.state == SavedFirecrackerState::ShutDown {
            let vm = FirecrackerVm {
                drive,
                specification,
                disk,
                directory: directory.to_path_buf(),
                state: Mutex::new(FirecrackerState::ShutDown),
            };

            return Ok((vm, None));
        }

        let snapshot = directory.join("snapshot");
        let memory = directory.join("memory");
        for (name, path) in [("snapshot", &snapshot), ("memory", &memory)] {
            let key = format!("{remote_checkpoint_root}/{name}");
            file_store
                .fetch(&key, path)
                .await
                .map_err(|_| Fault::Domain("File store: Fetching a save's file failed"))?;
        }

        drive.set_online(true);

        let (guest_connections, streams) =
            UnixSocketListener::listen(&directory.join(format!("{VSOCK}_{GUEST_CID}")))?;
        let (child, console) = start_firecracker(directory, None)?;
        api::wait_until_started(&directory.join(FIRECRACKER_LOG)).await;
        let api = Api::new(&directory.join(API_SOCKET));
        api.load_snapshot(&snapshot, &memory).await?;
        for path in [snapshot, memory] {
            tokio::fs::remove_file(&path)
                .await
                .map_err(|_| Fault::Domain("firecracker: Removing a snapshot file failed"))?;
        }

        let vm = FirecrackerVm {
            drive,
            specification,
            disk,
            directory: directory.to_path_buf(),
            state: Mutex::new(FirecrackerState::Running(RunningFirecracker {
                child,
                api,
                shell: Arc::new(Mutex::new(ConsoleShell::attach(console))),
                guest_connections,
            })),
        };

        Ok((vm, Some(streams)))
    }

    async fn boot(&self, at: SystemTime) -> Result<mpsc::Receiver<Stream>, Fault> {
        let mut state = self.state.lock().await;
        match *state {
            FirecrackerState::ShutDown => {}
            FirecrackerState::Running(_) => panic!("A running Firecracker VM isn't booted"),
        }
        self.drive.set_online(true);
        let image = Image::open(&self.specification.image);
        let resources = self.specification.resources;
        let directory = &self.directory;
        let config = directory.join("firecracker.json");
        let (guest_connections, streams) =
            UnixSocketListener::listen(&directory.join(format!("{VSOCK}_{GUEST_CID}")))?;
        let mut json = image.config(Path::new(DISK));
        json["vsock"] = json!({ "guest_cid": GUEST_CID, "uds_path": VSOCK });
        json["machine-config"] = json!({
            "vcpu_count": resources.cpus,
            "mem_size_mib": resources.memory_mib,
        });
        let json = serde_json::to_vec(&json).expect("A config is JSON");
        tokio::fs::write(&config, json)
            .await
            .map_err(|_| Fault::Domain("firecracker: Writing the config failed"))?;
        let (child, console) = start_firecracker(directory, Some(&config))?;
        let mut shell = ConsoleShell::start(console).await?;
        domain::set_clock(&mut shell, at).await?;

        *state = FirecrackerState::Running(RunningFirecracker {
            child,
            api: Api::new(&directory.join(API_SOCKET)),
            shell: Arc::new(Mutex::new(shell)),
            guest_connections,
        });

        Ok(streams)
    }

    /// Stops Firecracker and leaves the disk to the drive. When `forceful` is
    /// false, reboots the guest and waits for Firecracker to exit; when
    /// true, kills the Firecracker process directly.
    async fn shutdown(&self, forceful: bool) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        if forceful {
            if let FirecrackerState::Running(running) = &mut *state {
                running
                    .child
                    .kill()
                    .await
                    .expect("Firecracker can be killed");
                *state = FirecrackerState::ShutDown;
                self.drive.set_online(false);
                remove_sockets(&self.directory).await?;
            }

            return Ok(());
        }

        let running = state.running();
        running.api.send_ctrl_alt_del().await?;
        running
            .child
            .wait()
            .await
            .map_err(|_| Fault::Domain("firecracker: Waiting failed"))?;

        *state = FirecrackerState::ShutDown;
        self.drive.set_online(false);
        remove_sockets(&self.directory).await?;

        Ok(())
    }

    /// Pauses the VM if running, puts its save's files in `file_store` under
    /// `remote_checkpoint_root`, and returns when it paused. A running VM stays
    /// paused until `resume`.
    async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<FirecrackerCheckpointState, Fault> {
        let mut state = self.state.lock().await;
        if let FirecrackerState::Running(running) = &mut *state {
            running.api.set_state(VmState::Paused).await?;
        }
        let paused_at = SystemTime::now();
        let disk_key = format!("{remote_checkpoint_root}/disk");
        file_store
            .put(&disk_key, &self.disk)
            .await
            .map_err(|_| Fault::Domain("File store: Putting a save's file failed"))?;
        let FirecrackerState::Running(running) = &mut *state else {
            return Ok(FirecrackerCheckpointState {
                paused_at,
                state: SavedFirecrackerState::ShutDown,
            });
        };

        let snapshot = self.directory.join("snapshot");
        let memory = self.directory.join("memory");
        running.api.create_snapshot(&snapshot, &memory).await?;

        let log = self.directory.join(FIRECRACKER_LOG);
        let saved: [(&str, &Path); 3] = [
            ("snapshot", &snapshot),
            ("memory", &memory),
            (FIRECRACKER_LOG, &log),
        ];
        for (name, path) in saved {
            let key = format!("{remote_checkpoint_root}/{name}");
            file_store
                .put(&key, path)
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
            state: SavedFirecrackerState::Running,
        })
    }

    async fn resume(&self) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();
        running.guest_connections.end_connections();

        running.api.set_state(VmState::Resumed).await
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

    async fn shell(&self) -> Arc<Mutex<dyn GuestShell>> {
        let mut state = self.state.lock().await;

        state.running().shell.clone()
    }

    fn drive(&mut self) -> Option<&mut (dyn DomainDrive + 'static)> {
        if self.drive.is_online() {
            return None;
        }

        Some(&mut self.drive)
    }
}

/// Removes stale Firecracker API and vsock socket files left in `directory`
/// after shutdown.
async fn remove_sockets(directory: &Path) -> Result<(), Fault> {
    let vsock_listener = format!("{VSOCK}_{GUEST_CID}");
    for name in [API_SOCKET, VSOCK, vsock_listener.as_str()] {
        match tokio::fs::remove_file(directory.join(name)).await {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => {
                return Err(Fault::Domain(
                    "firecracker: Removing a stale socket file failed",
                ));
            }
        }
    }

    Ok(())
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
