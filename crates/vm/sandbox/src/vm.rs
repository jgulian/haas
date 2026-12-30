use std::fs::{self, Permissions};
use std::io;
use std::num::NonZeroU32;
use std::os::unix::fs::{PermissionsExt, chown};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tempfile::{Builder, TempDir};
use tokio::sync::Mutex;
use tokio::task::spawn_blocking;

use super::Sandbox;
use super::console::Pipes;
use disk::{Drive, copy_file};
use domain::network::GuestNetwork;
use domain::shell::{ConsoleShell, GuestCommand, GuestShell};
use domain::{Domain, DomainDrive, DomainMetadata, DomainState, Fault, IMAGE_ROOTFS};
use file_store::FileStore;

/// An image's directory, whose root disk a sandbox's starts as a copy of, and
/// how many gibibytes to add to it. Disk UID/GID zero maps to worker ID 1000.
/// Guest-writable files should belong to zero. The worker needs a traversable
/// path from / to the sandbox directory.
#[derive(Clone)]
pub struct SandboxSpecification {
    pub image: PathBuf,
    pub disk_gib: NonZeroU32,
}

/// Only running saves have external console pipes and CRIU images.
#[derive(Serialize, Deserialize)]
pub struct SandboxSave {
    pipes: Option<Pipes>,
}

/// Runs on a dedicated Linux worker with its own mount namespace, idmapped
/// loop mounts, fsfreeze, cgroup v2, `/dev/net/tun` and CRIU 4.2. The worker
/// supervisor must reap the worker cgroup on failure. Only the worker is
/// privileged. AppArmor mustn't take the guest's capabilities in its own user
/// namespace away, as Ubuntu's `bwrap-userns-restrict` profile does, or the
/// guest can't configure its card and CRIU can't restore it.
pub struct SandboxVm {
    running: Arc<Mutex<Option<Running>>>,
    drive: Drive,
    directory: Arc<TempDir>,
}

/// Drop order keeps the mounts alive until the tree exits, including on
/// cancellation while the blocking launch or restore is still in flight.
struct MountedGuest {
    tree: Sandbox,
    mount: Mount,
}

struct Running {
    guest: MountedGuest,
    shell: Arc<Mutex<dyn GuestShell>>,
    pipes: Pipes,
    network: Arc<GuestNetwork>,
}

/// The disk is mounted only while online. No worker device in a guest
/// filesystem is usable, and setuid files cannot grant privileges.
struct Mount {
    root: PathBuf,
    // A blocking operation can outlive its caller on cancellation.
    directory: Arc<TempDir>,
}

impl Mount {
    fn open(directory: Arc<TempDir>) -> io::Result<Self> {
        let root = directory.path().join("root");
        fs::create_dir(&root)?;
        let status = Command::new("mount")
            .args([
                "-t",
                "ext4",
                "-o",
                "loop,nodev,nosuid,X-mount.idmap=b:0:1000:1",
            ])
            .arg(directory.path().join("disk"))
            .arg(&root)
            .status()?;
        if !status.success() {
            fs::remove_dir(&root)?;
            return Err(io::Error::other("Mounting the sandbox disk failed"));
        }
        Ok(Self { root, directory })
    }

    /// The cgroup is already frozen. Flush the filesystem journal and keep
    /// kernel writes out of the disk copy until it is complete.
    fn snapshot(&self, copy: &Path) -> Result<(), Fault> {
        let freeze = |flag: &str| {
            Command::new("fsfreeze")
                .arg(flag)
                .arg(&self.root)
                .status()
                .expect("fsfreeze is installed")
                .success()
        };
        if !freeze("--freeze") {
            return Err(Fault::Domain("sandbox: Freezing the disk failed"));
        }
        let result = copy_file(&self.directory.path().join("disk"), copy);
        assert!(freeze("--unfreeze"), "A frozen sandbox disk can thaw");
        result
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        assert!(
            Command::new("umount")
                .arg(&self.root)
                .status()
                .expect("umount is installed")
                .success(),
            "The sandbox no longer holds its root"
        );
        fs::remove_dir(&self.root).expect("The mountpoint is empty");
    }
}

fn workspace(directory: &Path) -> Result<TempDir, Fault> {
    Builder::new()
        .permissions(Permissions::from_mode(0o711))
        .tempdir_in(directory.canonicalize().expect("The directory exists"))
        .map_err(|_| Fault::Domain("sandbox: Creating a working directory failed"))
}

impl SandboxVm {
    fn offline(directory: TempDir, drive: Drive) -> Self {
        Self {
            running: Arc::new(Mutex::new(None)),
            drive,
            directory: Arc::new(directory),
        }
    }

    /// Opens the guest's card once its namespace is there. A restored guest
    /// stays disconnected until it's resumed, and its shell is already past
    /// its readiness banner.
    async fn launch(&self, restore: Option<(TempDir, Pipes)>) -> Result<(), Fault> {
        let mut running = self.running.lock().await;
        assert!(running.is_none());
        let directory = self.directory.clone();
        let restored = restore.is_some();
        let (guest, console) = spawn_blocking(move || {
            let mount = Mount::open(directory)
                .map_err(|_| Fault::Domain("sandbox: Mounting the disk failed"))?;
            let (tree, console) = match restore {
                Some((images, pipes)) => Sandbox::restore(&mount.root, images.path(), &pipes),
                None => Sandbox::boot(&mount.root, "echo haas-shell-ready; exec /bin/sh"),
            }
            .map_err(|_| Fault::Domain("sandbox: Starting the guest failed"))?;
            Ok::<_, Fault>((MountedGuest { tree, mount }, console))
        })
        .await
        .expect("Sandbox launch did not panic")?;
        let pipes = console
            .pipes()
            .map_err(|_| Fault::Domain("sandbox: Identifying the pipes failed"))?;
        let console = console
            .attach()
            .map_err(|_| Fault::Domain("sandbox: Attaching the console failed"))?;
        let shell = if restored {
            ConsoleShell::attach(console)
        } else {
            ConsoleShell::start(console).await?
        };
        // The namespace exists once the shell in it answers, or is restored.
        let namespace = guest
            .tree
            .network_namespace()
            .map_err(|_| Fault::Domain("sandbox: Finding the namespace failed"))?;
        let network = GuestNetwork::open_in(namespace).await;
        if !restored {
            network.connect();
        }
        *running = Some(Running {
            guest,
            shell: Arc::new(Mutex::new(shell)),
            pipes,
            network: Arc::new(network),
        });
        self.drive.set_online(true);
        Ok(())
    }
}

impl Domain for SandboxVm {
    type Specification = SandboxSpecification;
    type State = SandboxSave;

    async fn create(spec: SandboxSpecification, directory: &Path) -> Result<Self, Fault> {
        let directory = workspace(directory)?;
        let drive = Drive::from_image(
            spec.image.join(IMAGE_ROOTFS),
            directory.path().join("disk"),
            spec.disk_gib,
        )
        .await?;
        Ok(Self::offline(directory, drive))
    }

    async fn restore(
        _spec: SandboxSpecification,
        state: &SandboxSave,
        root: &str,
        store: &impl FileStore,
        directory: &Path,
    ) -> Result<Self, Fault> {
        let directory = workspace(directory)?;
        let disk = directory.path().join("disk");
        store
            .fetch(&format!("{root}/disk"), &disk)
            .await
            .map_err(|_| Fault::Domain("sandbox: Fetching the disk failed"))?;
        let vm = Self::offline(directory, Drive::new(disk));
        if let Some(pipes) = &state.pipes {
            let images = workspace(vm.directory.path())?;
            let prefix = format!("{root}/criu");
            for key in store
                .list(&prefix)
                .await
                .map_err(|_| Fault::Domain("sandbox: Listing the images failed"))?
            {
                let name = Path::new(&key)
                    .file_name()
                    .expect("A CRIU image has a name");
                let image = images.path().join(name);
                store
                    .fetch(&key, &image)
                    .await
                    .map_err(|_| Fault::Domain("sandbox: Fetching a CRIU image failed"))?;
                // CRIU reads images after switching to the guest group.
                chown(&image, None, Some(1000)).expect("Worker sets the restore group");
                fs::set_permissions(image, Permissions::from_mode(0o640))
                    .expect("CRIU can read after switching groups");
            }
            vm.launch(Some((images, pipes.clone()))).await?;
        }
        Ok(vm)
    }

    async fn boot(&self) -> Result<(), Fault> {
        self.launch(None).await
    }

    async fn shutdown(&self, forceful: bool) -> Result<(), Fault> {
        let mut running = self.running.lock().await;
        if let Some(online) = running.as_mut()
            && !forceful
        {
            // Run the shell builtin so the sender survives. With no other
            // guest processes, kill reports that there are no recipients.
            online
                .guest
                .tree
                .thaw()
                .map_err(|_| Fault::Domain("sandbox: Thawing for shutdown failed"))?;
            online
                .shell
                .lock()
                .await
                .run(&GuestCommand::new(&["kill", "-TERM", "-1"]))
                .await?;
        }
        // A guest that's killed sends nothing, as when a VM is.
        if forceful && let Some(online) = running.as_ref() {
            online.network.disconnect();
        }
        let stopped = running.take();
        spawn_blocking(move || drop(stopped))
            .await
            .expect("The guest stopped");
        self.drive.set_online(false);
        Ok(())
    }

    async fn checkpoint_and_pause(
        &self,
        root: &str,
        store: &impl FileStore,
    ) -> Result<SandboxSave, Fault> {
        let mut running = self.running.clone().lock_owned().await;
        let images = workspace(self.directory.path())?;
        let mut disk = self.directory.path().join("disk");
        let (images, pipes) = if let Some(online) = running.as_mut() {
            let _shell = online.shell.clone().lock_owned().await;
            // The namespace's TCP stack runs on while the guest is frozen, and
            // mustn't move on from what's saved.
            online.network.disconnect();
            let (images, pipes) = spawn_blocking(move || {
                let online = running.as_mut().expect("The guest is online");
                online
                    .guest
                    .tree
                    .dump_and_freeze(images.path())
                    .map_err(|_| Fault::Domain("sandbox: Dumping guest processes failed"))?;
                online.guest.mount.snapshot(&images.path().join("disk"))?;
                Ok::<_, Fault>((images, online.pipes.clone()))
            })
            .await
            .expect("The dump did not panic")?;
            disk = images.path().join("disk");
            for entry in fs::read_dir(images.path()).expect("The dump exists") {
                let entry = entry.expect("The worker can read its own dump");
                let name = entry.file_name();
                let name = name.to_str().expect("CRIU uses ASCII names");
                if name.ends_with(".img") {
                    store
                        .put(&format!("{root}/criu/{name}"), &entry.path())
                        .await
                        .map_err(|_| Fault::Domain("sandbox: Saving a CRIU image failed"))?;
                }
            }
            (images, Some(pipes))
        } else {
            (images, None)
        };
        store
            .put(&format!("{root}/disk"), &disk)
            .await
            .map_err(|_| Fault::Domain("sandbox: Saving the disk failed"))?;
        drop(images);
        Ok(SandboxSave { pipes })
    }

    async fn resume(&self) -> Result<(), Fault> {
        let mut running = self.running.lock().await;
        let online = running.as_mut().expect("The guest is online");
        online.network.connect();
        online
            .guest
            .tree
            .thaw()
            .map_err(|_| Fault::Domain("sandbox: Thawing the guest failed"))
    }

    async fn metadata(&self) -> Result<DomainMetadata, Fault> {
        let running = self.running.lock().await;
        let paused = if let Some(online) = running.as_ref() {
            let events = fs::read_to_string(online.guest.tree.directory.join("cgroup.events"))
                .map_err(|_| Fault::Domain("sandbox: Reading the cgroup failed"))?;
            events.lines().any(|line| line == "frozen 1")
        } else {
            false
        };
        Ok(DomainMetadata {
            state: DomainState { paused },
        })
    }

    async fn shell(&self) -> Arc<Mutex<dyn GuestShell>> {
        self.running
            .lock()
            .await
            .as_ref()
            .expect("The guest is online")
            .shell
            .clone()
    }

    async fn network(&self) -> Option<Arc<GuestNetwork>> {
        self.running
            .lock()
            .await
            .as_ref()
            .map(|online| online.network.clone())
    }

    fn drive(&mut self) -> Option<&mut (dyn DomainDrive + 'static)> {
        (!self.drive.is_online()).then_some(&mut self.drive)
    }
}
