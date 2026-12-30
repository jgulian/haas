#[cfg(test)]
mod tests;

mod api;
mod image;

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::json;
use tempfile::NamedTempFile;
use tokio::io::{self, Join};
use tokio::net::unix::pipe::{self, Receiver, Sender};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

use self::api::{Api, VmState};
use self::image::Image;
use disk::{Drive, SavedImage};
pub use domain::Resources;
use domain::network::{GUEST_MAC, GuestNetwork, TAP};
use domain::shell::{ConsoleShell, GuestCommand, GuestShell};
use domain::{Domain, DomainDrive, DomainMetadata, DomainState, Fault};
use file_store::FileStore;

const FIRECRACKER_LOG: &str = "firecracker.log";

const API_SOCKET: &str = "firecracker.socket";

const DISK: &str = "rootfs.ext4";

/// The name of the disk's image in a save ([`SavedImage`]).
const SAVED_DISK: &str = "disk";

/// The name of the memory's image in a save ([`SavedImage`]).
const MEMORY: &str = "memory";

pub struct FirecrackerVm {
    drive: Drive,
    /// Where the VM's last save or restore holds the disk, which its next save
    /// builds on, or `None` before the first.
    saved_disk: Mutex<Option<SavedImage>>,
    specification: FirecrackerSpecification,
    disk: PathBuf,
    directory: PathBuf,
    state: Mutex<FirecrackerState>,
}

enum FirecrackerState {
    Running(Box<RunningFirecracker>),
    ShutDown,
}

struct RunningFirecracker {
    child: Child,
    api: Api,
    /// The guest's memory as the last save or restore since Firecracker
    /// started had it, or an empty file before the first. A snapshot only
    /// writes the pages that changed since into it ([`Api::create_snapshot`]).
    /// A restored guest's memory is mapped from it, but privately, so the guest
    /// has its own copies of the pages that changed already.
    memory: NamedTempFile,
    /// Where the last save or restore since Firecracker started holds the
    /// memory, which the next save builds on, or `None` before the first: a
    /// booted guest's memory starts anew.
    saved_memory: Option<SavedImage>,
    shell: Arc<Mutex<ConsoleShell<Join<Receiver, Sender>>>>,
    network: Arc<GuestNetwork>,
}

/// Whether a [`FirecrackerCheckpointState`] captured a running VM or a
/// shut-down disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum SavedFirecrackerState {
    /// The save also holds the paused VM's snapshot, and its memory as a chain
    /// of `memory_layers` layers ([`SavedImage`]).
    Running {
        memory_layers: usize,
    },
    ShutDown,
}

#[derive(Serialize, Deserialize)]
pub struct FirecrackerCheckpointState {
    /// How many layers the save's chain of the disk has ([`SavedImage`]).
    disk_layers: usize,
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

impl FirecrackerState {
    fn running(&mut self) -> &mut RunningFirecracker {
        let FirecrackerState::Running(running) = self else {
            panic!("A Firecracker VM is running for this");
        };

        running
    }
}

impl Domain for FirecrackerVm {
    type Specification = FirecrackerSpecification;
    type State = FirecrackerCheckpointState;

    /// A fresh disk grown by [`Drive::from_image`], not yet booted.
    async fn create(
        specification: FirecrackerSpecification,
        directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        let disk = directory.join(DISK);
        let drive = Drive::from_image(
            Image::open(&specification.image).rootfs,
            disk.clone(),
            specification.resources.disk_gib,
        )
        .await?;

        Ok(FirecrackerVm {
            drive,
            saved_disk: Mutex::new(None),
            specification,
            disk,
            directory: directory.to_path_buf(),
            state: Mutex::new(FirecrackerState::ShutDown),
        })
    }

    /// Rebuilds the disk, and a running VM's memory, from the save's chains
    /// ([`SavedImage::restore`]), which the VM's next save builds on.
    async fn restore(
        specification: FirecrackerSpecification,
        state: &FirecrackerCheckpointState,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        directory: &Path,
    ) -> Result<FirecrackerVm, Fault> {
        let disk = directory.join(DISK);
        let disk_file = File::create_new(&disk)
            .map_err(|_| Fault::Domain("firecracker: Making the disk file failed"))?;
        let saved_disk = SavedImage::restore(
            SAVED_DISK,
            state.disk_layers,
            remote_checkpoint_root,
            directory,
            file_store,
            &disk_file,
        )
        .await?;
        let drive = Drive::new(disk.clone());

        let SavedFirecrackerState::Running { memory_layers } = state.state else {
            let vm = FirecrackerVm {
                drive,
                saved_disk: Mutex::new(Some(saved_disk)),
                specification,
                disk,
                directory: directory.to_path_buf(),
                state: Mutex::new(FirecrackerState::ShutDown),
            };

            return Ok(vm);
        };

        let snapshot = directory.join("snapshot");
        file_store
            .fetch(&format!("{remote_checkpoint_root}/snapshot"), &snapshot)
            .await
            .map_err(|_| Fault::Domain("File store: Fetching a save's file failed"))?;
        let memory = new_memory_file(directory)?;
        let saved_memory = SavedImage::restore(
            MEMORY,
            memory_layers,
            remote_checkpoint_root,
            directory,
            file_store,
            memory.as_file(),
        )
        .await?;

        drive.set_online(true);

        let network = Arc::new(GuestNetwork::create().await);
        let (child, console) = start_firecracker(directory, None, &network)?;
        api::wait_until_started(&directory.join(FIRECRACKER_LOG)).await;
        let api = Api::new(&directory.join(API_SOCKET));
        api.load_snapshot(&snapshot, memory.path()).await?;
        tokio::fs::remove_file(&snapshot)
            .await
            .map_err(|_| Fault::Domain("firecracker: Removing a snapshot file failed"))?;

        let vm = FirecrackerVm {
            drive,
            saved_disk: Mutex::new(Some(saved_disk)),
            specification,
            disk,
            directory: directory.to_path_buf(),
            state: Mutex::new(FirecrackerState::Running(Box::new(RunningFirecracker {
                child,
                api,
                memory,
                saved_memory: Some(saved_memory),
                shell: Arc::new(Mutex::new(ConsoleShell::attach(console))),
                network,
            }))),
        };

        Ok(vm)
    }

    async fn boot(&self) -> Result<(), Fault> {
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
        let mut json = image.config(Path::new(DISK));
        json["machine-config"] = json!({
            "vcpu_count": resources.cpus,
            "mem_size_mib": resources.memory_mib,
            "track_dirty_pages": true,
        });
        json["network-interfaces"] = json!([{
            "iface_id": "eth0",
            "host_dev_name": TAP,
            "guest_mac": GUEST_MAC,
        }]);
        let json = serde_json::to_vec(&json).expect("A config is JSON");
        tokio::fs::write(&config, json)
            .await
            .map_err(|_| Fault::Domain("firecracker: Writing the config failed"))?;
        let memory = new_memory_file(directory)?;
        let network = Arc::new(GuestNetwork::create().await);
        let (child, console) = start_firecracker(directory, Some(&config), &network)?;
        let shell = ConsoleShell::start(console).await?;

        *state = FirecrackerState::Running(Box::new(RunningFirecracker {
            child,
            api: Api::new(&directory.join(API_SOCKET)),
            memory,
            saved_memory: None,
            shell: Arc::new(Mutex::new(shell)),
            network,
        }));

        Ok(())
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
                remove_api_socket(&self.directory).await?;
            }

            return Ok(());
        }

        let running = state.running();
        let reboot = GuestCommand::new(&["reboot"]);
        running
            .shell
            .lock()
            .await
            .run(&reboot)
            .await
            .and_then(|output| output.succeeded())?;
        running
            .child
            .wait()
            .await
            .map_err(|_| Fault::Domain("firecracker: Waiting failed"))?;

        *state = FirecrackerState::ShutDown;
        self.drive.set_online(false);
        remove_api_socket(&self.directory).await?;

        Ok(())
    }

    /// Saves the VM under `remote_checkpoint_root` in `file_store`. A running
    /// VM stays paused until [`Domain::resume`].
    /// The disk, and a running VM's memory, are saved on the chains of the last
    /// save or restore ([`SavedImage::save`]).
    async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<FirecrackerCheckpointState, Fault> {
        let mut state = self.state.lock().await;
        if let FirecrackerState::Running(running) = &mut *state {
            running.api.set_state(VmState::Paused).await?;
        }
        let mut saved_disk = self.saved_disk.lock().await;
        let disk_file = File::open(&self.disk)
            .map_err(|_| Fault::Domain("firecracker: Opening the disk file failed"))?;
        let disk = SavedImage::save(
            saved_disk.as_ref(),
            SAVED_DISK,
            &disk_file,
            remote_checkpoint_root,
            &self.directory,
            file_store,
        )
        .await?;
        let disk_layers = disk.layers();
        *saved_disk = Some(disk);
        let FirecrackerState::Running(running) = &mut *state else {
            return Ok(FirecrackerCheckpointState {
                disk_layers,
                state: SavedFirecrackerState::ShutDown,
            });
        };

        let snapshot = self.directory.join("snapshot");
        running
            .api
            .create_snapshot(&snapshot, running.memory.path())
            .await?;
        let saved_memory = SavedImage::save(
            running.saved_memory.as_ref(),
            MEMORY,
            running.memory.as_file(),
            remote_checkpoint_root,
            &self.directory,
            file_store,
        )
        .await?;
        let memory_layers = saved_memory.layers();

        let log = self.directory.join(FIRECRACKER_LOG);
        let saved: [(&str, &Path); 2] = [("snapshot", &snapshot), (FIRECRACKER_LOG, &log)];
        for (name, path) in saved {
            let key = format!("{remote_checkpoint_root}/{name}");
            file_store
                .put(&key, path)
                .await
                .map_err(|_| Fault::Domain("File store: Putting a save's file failed"))?;
        }
        tokio::fs::remove_file(&snapshot)
            .await
            .map_err(|_| Fault::Domain("firecracker: Removing a snapshot file failed"))?;
        running.saved_memory = Some(saved_memory);

        Ok(FirecrackerCheckpointState {
            disk_layers,
            state: SavedFirecrackerState::Running { memory_layers },
        })
    }

    async fn resume(&self) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        state.running().api.set_state(VmState::Resumed).await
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

    async fn network(&self) -> Option<Arc<GuestNetwork>> {
        match &*self.state.lock().await {
            FirecrackerState::Running(running) => Some(running.network.clone()),
            FirecrackerState::ShutDown => None,
        }
    }

    fn drive(&mut self) -> Option<&mut (dyn DomainDrive + 'static)> {
        if self.drive.is_online() {
            return None;
        }

        Some(&mut self.drive)
    }
}

/// An empty file in `directory` for a Firecracker that's about to start to keep
/// the guest's memory in ([`RunningFirecracker::memory`]).
fn new_memory_file(directory: &Path) -> Result<NamedTempFile, Fault> {
    NamedTempFile::new_in(directory)
        .map_err(|_| Fault::Domain("firecracker: Making the memory file failed"))
}

/// Removes the stale Firecracker API socket file left in `directory` after
/// shutdown.
async fn remove_api_socket(directory: &Path) -> Result<(), Fault> {
    match tokio::fs::remove_file(directory.join(API_SOCKET)).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(Fault::Domain(
            "firecracker: Removing a stale socket file failed",
        )),
    }
}

/// Starts Firecracker in `directory`, inside `network`'s namespace, where it
/// opens the TAP on boot and again when it loads a snapshot.
fn start_firecracker(
    directory: &Path,
    config: Option<&Path>,
    network: &GuestNetwork,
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
    network.start_inside(&mut firecracker);
    let child = firecracker
        .stdin(Stdio::from(firecrackers_input))
        .stdout(Stdio::from(firecrackers_output))
        .stderr(stderr)
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| Fault::Domain("firecracker: Spawning failed"))?;

    Ok((child, io::join(output, input)))
}
