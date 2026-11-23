//! A QEMU machine you boot, run commands in, checkpoint and restore. It and its save are the
//! only types outside this module anyone uses.

#[cfg(test)]
mod tests;

mod command;
mod migration;
mod qmp;
mod ram;
mod specification;
mod vsock;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::{fs, net::UnixStream, process::Child, sync::Mutex};

pub use self::specification::{QemuSpecification, Resources};
use self::{
    command::{CONSOLE_LOG, QEMU_LOG, QemuCommand},
    qmp::{Cont, Qmp, QueryStatus, Quit, Stop},
    ram::GuestRam,
    vsock::VsockListener,
};
use ::disk::Drive;
use channel::{Channels, ChannelsState};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::capabilities::list::{Capabilities, CapabilitiesSave};
use domain::capabilities::{Capability, SetupKind};
use domain::shell::{ConsoleShell, GuestCommand, GuestShell};
use domain::{Domain, DomainControl, DomainDrive, DomainMetadata, DomainSave, DomainState, Fault};
use file_store::FileStore;

const GUEST_LOG: &str = "/dev/ttyS0";

/// The OS disk in an image's directory. Another layer builds and caches images.
const IMAGE_DISK: &str = "base.raw";

/// The live disk file in the VM's directory.
const DISK: &str = "disk";

/// A QEMU machine.
pub struct QemuVm {
    control: QemuControl,
    capabilities: Capabilities,
    spec: QemuSpecification,
    directory: PathBuf,
    state: Mutex<QemuState>,
}

enum QemuState {
    Created,
    Running(Box<RunningQemu>),
    ShutDown,
}

struct RunningQemu {
    child: Child,
    ram: GuestRam,
    qmp: Qmp,
    shell: Arc<Mutex<ConsoleShell<UnixStream>>>,
}

#[derive(Serialize, Deserialize)]
pub struct QemuCheckpointState {
    paused_at: SystemTime,
    capabilities: CapabilitiesSave,
    channels: ChannelsState,
}

impl QemuVm {
    pub(crate) async fn kill(self) {
        if let QemuState::Running(mut running) = self.state.into_inner() {
            running.child.kill().await.expect("QEMU can be killed");
        }
    }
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

#[derive(Clone)]
pub struct QemuControl {
    channels: Arc<Channels>,
    drive: Drive,
}

impl DomainControl for QemuControl {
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

impl Domain for QemuVm {
    type Specification = QemuSpecification;
    type Control = QemuControl;
    type State = QemuCheckpointState;

    /// A copy of the image's disk, grown by the specification's disk size, not yet booted.
    async fn create(
        mut specification: QemuSpecification,
        mut capabilities: Capabilities,
        directory: &Path,
    ) -> Result<QemuVm, Fault> {
        let disk = directory.join(DISK);
        let mut drive = Drive::new(disk.clone());
        let filling = drive.clone();
        let (source, target) = (specification.image.join(IMAGE_DISK), disk);
        let extra_bytes = specification.disk_bytes();
        tokio::task::spawn_blocking(move || {
            ::disk::copy_file(&source, &target)?;
            filling.grow(extra_bytes)
        })
        .await
        .expect("Filling a disk doesn't panic")?;

        capabilities.setup(SetupKind::Startup(&mut drive), &mut specification)?;
        Channels::setup(&mut drive)?;
        let control = QemuControl {
            channels: Arc::new(Channels::new(specification.channels.clone(), None)),
            drive,
        };
        capabilities.attach(None, &control);

        Ok(QemuVm {
            control,
            capabilities,
            spec: specification,
            directory: directory.to_path_buf(),
            state: Mutex::new(QemuState::Created),
        })
    }

    async fn restore(
        mut specification: QemuSpecification,
        mut capabilities: Capabilities,
        state: &QemuCheckpointState,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        directory: &Path,
    ) -> Result<QemuVm, Fault> {
        let disk = directory.join(DISK);
        let saved_ram = directory.join("ram");
        let devices = directory.join("devices");
        for (name, path) in [("disk", &disk), ("ram", &saved_ram), ("devices", &devices)] {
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

        capabilities.setup(SetupKind::Recover(&state.capabilities), &mut specification)?;
        let control = QemuControl {
            channels: Arc::new(Channels::new(
                specification.channels.clone(),
                Some(state.channels.clone()),
            )),
            drive: Drive::new(disk.clone()),
        };
        capabilities.attach(Some(&state.capabilities), &control);
        control.drive.set_online(true);

        let (vsock, streams) = VsockListener::listen()?;
        control.channels.connect(streams);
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

        Ok(QemuVm {
            control,
            capabilities,
            spec: specification,
            directory: directory.to_path_buf(),
            state: Mutex::new(QemuState::Running(Box::new(RunningQemu {
                child,
                ram,
                qmp,
                shell: Arc::new(Mutex::new(ConsoleShell::attach(console))),
            }))),
        })
    }

    /// Returns once the guest's shell answers, with its clock at `at`.
    async fn boot(&self, at: SystemTime) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        match *state {
            QemuState::Created => {}
            QemuState::Running(_) => panic!("A running QEMU VM isn't booted"),
            QemuState::ShutDown => unimplemented!("Booting a QEMU VM again after a shutdown"),
        }
        self.control.drive.set_online(true);
        let ram = GuestRam::create(self.spec.ram_bytes())?;
        let (vsock, streams) = VsockListener::listen()?;
        self.control.channels.connect(streams);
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
        self.control.channels.start(&mut shell, GUEST_LOG).await?;
        self.capabilities.start(&mut shell, GUEST_LOG).await?;

        *state = QemuState::Running(Box::new(RunningQemu {
            child,
            ram,
            qmp,
            shell: Arc::new(Mutex::new(shell)),
        }));

        Ok(())
    }

    /// Powers the guest off and waits for QEMU to exit, which leaves the disk to the drive.
    async fn shutdown(&self) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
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
        self.control.drive.set_online(false);

        Ok(())
    }

    /// Pauses the VM, puts its save's files in `file_store` under `remote_checkpoint_root`, and
    /// returns when it paused. The VM stays paused until `resume`.
    async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<QemuCheckpointState, Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();

        let channels = self.control.channels.checkpoint_and_pause().await?;
        running.qmp.execute(Stop {}).await?;
        let paused_at = SystemTime::now();
        let devices = self.directory.join("devices");
        migration::save_devices(&running.qmp, &devices).await?;

        let saved = [
            ("disk", self.directory.join(DISK)),
            ("ram", running.ram.path()),
            ("devices", devices.clone()),
            (QEMU_LOG, self.directory.join(QEMU_LOG)),
            (CONSOLE_LOG, self.directory.join(CONSOLE_LOG)),
        ];
        for (name, path) in saved {
            let key = format!("{remote_checkpoint_root}/{name}");
            file_store
                .put(&key, &path)
                .await
                .map_err(|_| Fault::Domain("File store: Putting a save's file failed"))?;
        }
        fs::remove_file(&devices)
            .await
            .map_err(|_| Fault::Domain("Device state: Removing the file failed"))?;

        Ok(QemuCheckpointState {
            paused_at,
            capabilities: self.capabilities.save(),
            channels,
        })
    }

    /// Resumes the paused VM, with the guest's clock set to `at`.
    async fn resume(&self, at: SystemTime) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();
        running.qmp.execute(Cont {}).await?;
        self.control.channels.resume();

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

    fn control(&mut self) -> &mut QemuControl {
        &mut self.control
    }

    fn get_capability<C: Capability>(&self) -> Option<&C> {
        self.capabilities.get()
    }

    async fn kill(self) {
        QemuVm::kill(self).await;
    }
}
