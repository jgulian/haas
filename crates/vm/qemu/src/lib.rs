//! A QEMU machine you boot, run commands in, checkpoint and restore. It and its
//! save are the only types outside this module anyone uses.

#[cfg(test)]
mod tests;

mod command;
mod migration;
mod qmp;
mod ram;
mod specification;
mod vsock;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use tokio::fs;
use tokio::net::UnixStream;
use tokio::process::Child;
use tokio::sync::{Mutex, mpsc};

use self::command::{CONSOLE_LOG, QEMU_LOG, QemuCommand};
use self::qmp::{Cont, Qmp, QueryStatus, Quit, Stop};
use self::ram::GuestRam;
pub use self::specification::{QemuSpecification, Resources};
use self::vsock::VsockListener;
use ::disk::Drive;
use domain::shell::{ConsoleShell, GuestCommand, GuestShell};
use domain::{Domain, DomainDrive, DomainMetadata, DomainSave, DomainState, Fault};
use file_store::FileStore;
use stream::Stream;

/// The OS disk in an image's directory. Another layer builds and caches images.
const IMAGE_DISK: &str = "base.raw";

/// The live disk file in the VM's directory.
const DISK: &str = "disk";

/// A QEMU machine.
pub struct QemuVm {
    drive: Drive,
    spec: QemuSpecification,
    directory: PathBuf,
    state: Mutex<QemuState>,
}

/// Whether a QEMU process runs the VM.
enum QemuState {
    /// QEMU runs the guest, or holds it paused.
    Running(Box<RunningQemu>),
    /// No QEMU runs: the VM was just created, restored from a shut-down save,
    /// or shut down.
    ShutDown,
}

struct RunningQemu {
    child: Child,
    ram: GuestRam,
    qmp: Qmp,
    shell: Arc<Mutex<ConsoleShell<UnixStream>>>,
}

/// Whether a [`QemuCheckpointState`] captured a running VM or a shut-down disk.
#[derive(PartialEq, Eq, Serialize, Deserialize)]
enum SavedQemuState {
    /// The save also holds the paused VM's RAM and device state.
    Running,
    /// The save holds only the disk.
    ShutDown,
}

#[derive(Serialize, Deserialize)]
pub struct QemuCheckpointState {
    paused_at: SystemTime,
    /// Which files the save holds.
    state: SavedQemuState,
}

impl QemuState {
    fn running(&mut self) -> &mut RunningQemu {
        let QemuState::Running(running) = self else {
            panic!("A QEMU VM is running for this");
        };

        running
    }
}

impl DomainSave for QemuCheckpointState {
    fn system_time(&self) -> SystemTime {
        self.paused_at
    }
}

impl Domain for QemuVm {
    type Specification = QemuSpecification;
    type State = QemuCheckpointState;

    /// A copy of the image's disk, grown by the specification's disk size, not
    /// yet booted.
    async fn create(specification: QemuSpecification, directory: &Path) -> Result<QemuVm, Fault> {
        let disk = directory.join(DISK);
        let drive = Drive::new(disk.clone());
        let (source, target) = (specification.image.join(IMAGE_DISK), disk);
        let extra_bytes = specification.disk_bytes();
        let drive = tokio::task::spawn_blocking(move || {
            ::disk::copy_file(&source, &target)?;
            drive.grow(extra_bytes)?;

            Ok::<Drive, Fault>(drive)
        })
        .await
        .expect("Filling a disk doesn't panic")?;

        Ok(QemuVm {
            drive,
            spec: specification,
            directory: directory.to_path_buf(),
            state: Mutex::new(QemuState::ShutDown),
        })
    }

    async fn restore(
        specification: QemuSpecification,
        state: &QemuCheckpointState,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        directory: &Path,
    ) -> Result<(QemuVm, Option<mpsc::Receiver<Stream>>), Fault> {
        let disk = directory.join(DISK);
        let disk_key = format!("{remote_checkpoint_root}/disk");
        file_store
            .fetch(&disk_key, &disk)
            .await
            .map_err(|_| Fault::Domain("File store: Fetching a save's file failed"))?;
        let drive = Drive::new(disk.clone());

        if state.state == SavedQemuState::ShutDown {
            let vm = QemuVm {
                drive,
                spec: specification,
                directory: directory.to_path_buf(),
                state: Mutex::new(QemuState::ShutDown),
            };

            return Ok((vm, None));
        }

        let saved_ram = directory.join("ram");
        let devices = directory.join("devices");
        for (name, path) in [("ram", &saved_ram), ("devices", &devices)] {
            let key = format!("{remote_checkpoint_root}/{name}");
            file_store
                .fetch(&key, path)
                .await
                .map_err(|_| Fault::Domain("File store: Fetching a save's file failed"))?;
        }
        let ram = GuestRam::create(specification.ram_bytes())?;
        fs::copy(&saved_ram, ram.path())
            .await
            .map_err(|_| Fault::Domain("memfd: Filling the guest's RAM failed"))?;

        drive.set_online(true);

        let (vsock, streams) = VsockListener::listen()?;
        let (qmp, qemus_qmp) = domain::socket_pair();
        let (console, qemus_console) = domain::socket_pair();
        let child = QemuCommand::restore(
            &specification,
            &disk,
            &ram,
            vsock.cid,
            qemus_qmp,
            qemus_console,
            directory,
        )
        .spawn()?;
        let qmp = Qmp::start(qmp).await?;
        migration::load_devices(&qmp, &devices).await?;
        for path in [saved_ram, devices] {
            fs::remove_file(&path)
                .await
                .map_err(|_| Fault::Domain("qemu: Removing a save's file failed"))?;
        }

        let vm = QemuVm {
            drive,
            spec: specification,
            directory: directory.to_path_buf(),
            state: Mutex::new(QemuState::Running(Box::new(RunningQemu {
                child,
                ram,
                qmp,
                shell: Arc::new(Mutex::new(ConsoleShell::attach(console))),
            }))),
        };

        Ok((vm, Some(streams)))
    }

    async fn boot(&self, at: SystemTime) -> Result<mpsc::Receiver<Stream>, Fault> {
        let mut state = self.state.lock().await;
        match *state {
            QemuState::ShutDown => {}
            QemuState::Running(_) => panic!("A running QEMU VM isn't booted"),
        }
        self.drive.set_online(true);
        let ram = GuestRam::create(self.spec.ram_bytes())?;
        let (vsock, streams) = VsockListener::listen()?;
        let (qmp, qemus_qmp) = domain::socket_pair();
        let (console, qemus_console) = domain::socket_pair();
        let child = QemuCommand::boot(
            &self.spec,
            &self.directory.join(DISK),
            &ram,
            vsock.cid,
            qemus_qmp,
            qemus_console,
            &self.directory,
        )
        .spawn()?;
        let qmp = Qmp::start(qmp).await?;
        let mut shell = ConsoleShell::start(console).await?;
        domain::set_clock(&mut shell, at).await?;

        *state = QemuState::Running(Box::new(RunningQemu {
            child,
            ram,
            qmp,
            shell: Arc::new(Mutex::new(shell)),
        }));

        Ok(streams)
    }

    /// Stops QEMU and leaves the disk to the drive. When `forceful` is false,
    /// powers the guest off and waits for QEMU to exit; when true, kills
    /// the QEMU process directly.
    async fn shutdown(&self, forceful: bool) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        if forceful {
            if let QemuState::Running(running) = &mut *state {
                running.child.kill().await.expect("QEMU can be killed");
                *state = QemuState::ShutDown;
                self.drive.set_online(false);
            }

            return Ok(());
        }

        let running = state.running();
        let mut events = running.qmp.subscribe();
        let poweroff = GuestCommand::new(&["poweroff"]);
        running
            .shell
            .lock()
            .await
            .run(&poweroff)
            .await
            .and_then(|output| output.succeeded())?;
        events.until(|event| event.event == "SHUTDOWN").await?;
        running.qmp.execute(Quit {}).await?;
        running
            .child
            .wait()
            .await
            .map_err(|_| Fault::Domain("qemu-system-x86_64: Waiting failed"))?;

        *state = QemuState::ShutDown;
        self.drive.set_online(false);

        Ok(())
    }

    /// Pauses the VM if running, puts its save's files in `file_store` under
    /// `remote_checkpoint_root`, and returns when it paused. A running VM stays
    /// paused until `resume`.
    async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<QemuCheckpointState, Fault> {
        let state = self.state.lock().await;
        if let QemuState::Running(running) = &*state {
            running.qmp.execute(Stop {}).await?;
        }
        let paused_at = SystemTime::now();
        let disk_key = format!("{remote_checkpoint_root}/disk");
        file_store
            .put(&disk_key, &self.directory.join(DISK))
            .await
            .map_err(|_| Fault::Domain("File store: Putting a save's file failed"))?;
        let QemuState::Running(running) = &*state else {
            return Ok(QemuCheckpointState {
                paused_at,
                state: SavedQemuState::ShutDown,
            });
        };

        let devices = self.directory.join("devices");
        migration::save_devices(&running.qmp, &devices).await?;

        let ram = running.ram.path();
        let qemu_log = self.directory.join(QEMU_LOG);
        let console_log = self.directory.join(CONSOLE_LOG);
        let saved: [(&str, &Path); 4] = [
            ("ram", &ram),
            ("devices", &devices),
            (QEMU_LOG, &qemu_log),
            (CONSOLE_LOG, &console_log),
        ];
        for (name, path) in saved {
            let key = format!("{remote_checkpoint_root}/{name}");
            file_store
                .put(&key, path)
                .await
                .map_err(|_| Fault::Domain("File store: Putting a save's file failed"))?;
        }
        fs::remove_file(&devices)
            .await
            .map_err(|_| Fault::Domain("Device state: Removing the file failed"))?;

        Ok(QemuCheckpointState {
            paused_at,
            state: SavedQemuState::Running,
        })
    }

    /// Resumes the paused VM, with the guest's clock set to `at`.
    async fn resume(&self, at: SystemTime) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();
        running.qmp.execute(Cont {}).await?;

        let mut shell = running.shell.lock().await;

        domain::set_clock(&mut *shell, at).await
    }

    async fn metadata(&self) -> Result<DomainMetadata, Fault> {
        let state = self.state.lock().await;
        let QemuState::Running(running) = &*state else {
            return Ok(DomainMetadata {
                state: DomainState { paused: false },
            });
        };
        let status = running.qmp.execute(QueryStatus {}).await?;

        Ok(DomainMetadata {
            state: DomainState {
                paused: !status.running,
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
