//! A QEMU machine you boot, run commands in, checkpoint and restore. It and its save are the
//! only types outside this module anyone uses.

#[cfg(test)]
mod tests;

mod command;
mod disk;
mod image;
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
use tokio::{fs, process::Child, sync::Mutex};

pub(crate) use self::specification::{QemuSpecification, Resources};
use self::{
    command::{CONSOLE_LOG, QEMU_LOG, QemuCommand},
    disk::Disk,
    image::Image,
    qmp::{Cont, Qmp, QueryStatus, Quit, Stop},
    ram::GuestRam,
    vsock::VsockListener,
};
use super::{
    Domain, DomainControl, DomainDrive, DomainMetadata, DomainState, Fault,
    capabilities::{Capabilities, Capability},
    channel::Channels,
    disk::Drive,
    set_clock,
    shell::{ConsoleShell, GuestCommand, GuestShell},
    socket_pair,
};
use crate::{
    storage::file_store::FileStore,
    util::checkpoint_queue::{CheckpointedReceiver, CheckpointedSender},
};

const GUEST_LOG: &str = "/dev/ttyS0";

/// A QEMU machine.
pub(crate) struct QemuVm {
    control: QemuControl,
    capabilities: Capabilities,
    disk: Disk,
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
    shell: Arc<Mutex<ConsoleShell>>,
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

#[derive(Clone)]
pub(crate) struct QemuControl {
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
    type State = SystemTime;

    /// A workspace holding the specification's archive, not yet booted.
    async fn create(
        mut specification: QemuSpecification,
        mut capabilities: Capabilities,
        directory: &Path,
    ) -> Result<QemuVm, Fault> {
        let image = Image::open(&specification.image).await?;
        let mut disk = Disk::create(
            &image,
            specification.archive.as_deref(),
            specification.disk_bytes(),
            directory,
        )
        .await?;
        capabilities.setup(&mut specification, &mut disk.drive)?;
        let control = QemuControl {
            channels: Arc::new(Channels::new(specification.channels.clone())),
            drive: disk.drive.clone(),
        };
        capabilities.attach(&control);

        Ok(QemuVm {
            control,
            capabilities,
            disk,
            spec: specification,
            directory: directory.to_path_buf(),
            state: Mutex::new(QemuState::Created),
        })
    }

    async fn restore(
        _specification: QemuSpecification,
        _capabilities: Capabilities,
        _state: &SystemTime,
        _directory: &Path,
    ) -> Result<QemuVm, Fault> {
        unimplemented!("Restoring a QEMU VM")
    }

    /// Returns once the guest's shell answers, with its clock at `at`.
    async fn boot(&self, at: SystemTime) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        match *state {
            QemuState::Created => {}
            QemuState::Running(_) => panic!("A running QEMU VM isn't booted"),
            QemuState::ShutDown => unimplemented!("Booting a QEMU VM again after a shutdown"),
        }
        self.disk.drive.set_online(true);
        let ram = GuestRam::create(self.spec.ram_bytes())?;
        let (vsock, streams) = VsockListener::listen()?;
        self.control.channels.connect(streams);
        let (qmp, qemus_qmp) = socket_pair();
        let (console, qemus_console) = socket_pair();
        let child = QemuCommand::boot(
            &self.spec,
            &self.disk,
            &ram,
            vsock.cid,
            qemus_qmp,
            qemus_console,
            &self.directory,
        )
        .spawn()?;
        let qmp = Qmp::start(qmp).await?;
        let mut shell = ConsoleShell::start(console).await?;
        set_clock(&mut shell, at).await?;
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
        self.disk.drive.set_online(false);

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

        running.qmp.execute(Stop {}).await?;
        let paused_at = SystemTime::now();
        let devices = self.directory.join("devices");
        migration::save_devices(&running.qmp, &devices).await?;

        let saved = [
            ("disk", self.disk.live.clone()),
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

        Ok(paused_at)
    }

    /// Resumes the paused VM, with the guest's clock set to `at`.
    async fn resume(&self, at: SystemTime) -> Result<(), Fault> {
        let mut state = self.state.lock().await;
        let running = state.running();
        running.qmp.execute(Cont {}).await?;

        let mut shell = running.shell.lock().await;

        set_clock(&mut *shell, at).await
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
