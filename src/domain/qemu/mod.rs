//! A QEMU machine you boot, run commands in, checkpoint and restore. It and its save are the
//! only types outside this module anyone uses.

#[cfg(test)]
mod tests;

mod command;
mod disk;
mod files;
mod image;
mod qmp;
mod ram;
mod save;
mod specification;
mod vsock;

use std::{path::Path, sync::Arc, time::SystemTime};

use rmpv::Value;
use tokio::{process::Child, sync::Mutex};

use self::{
    command::QemuCommand,
    disk::Disk,
    files::{FileKind, VmFiles},
    image::Image,
    qmp::{Cont, Qmp, QueryStatus, Quit, Stop},
    ram::{GuestRam, RamImage, RamPages},
    save::{QemuVersion, SaveImages, migration},
    vsock::VsockListener,
};
pub(crate) use self::{
    save::SaveManifest,
    specification::{QemuSpecification, Resources},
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
use crate::util::checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};

const GUEST_LOG: &str = "/dev/ttyS0";

/// A QEMU machine.
pub(crate) struct QemuVm {
    control: QemuControl,
    capabilities: Capabilities,
    disk: Disk,
    /// The last save's images, which the next save starts from.
    previous: Option<SaveImages>,
    spec: QemuSpecification,
    files: VmFiles,
    platform: String,
    state: QemuState,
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
    pages: RamPages,
    qemu: QemuVersion,
}

impl QemuVm {
    /// Resolves if the guest stops on its own.
    pub(crate) async fn exited(&mut self) -> Fault {
        unimplemented!()
    }

    pub(crate) async fn kill(self) {
        if let QemuState::Running(mut running) = self.state {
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
    type State = SaveManifest;

    /// A workspace holding the specification's archive, not yet booted.
    async fn create(
        mut specification: QemuSpecification,
        mut capabilities: Capabilities,
        directory: &Path,
    ) -> Result<QemuVm, Fault> {
        let image = Image::open(&specification.image).await?;
        let mut files = VmFiles::open(directory.to_path_buf(), 0);
        let mut disk = Disk::create(
            &image,
            specification.archive.as_deref(),
            specification.disk_bytes(),
            &mut files,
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
            previous: None,
            spec: specification,
            files,
            platform: image.metadata.platform.clone(),
            state: QemuState::Created,
        })
    }

    async fn restore(
        _specification: QemuSpecification,
        _capabilities: Capabilities,
        _state: &SaveManifest,
        _directory: &Path,
    ) -> Result<QemuVm, Fault> {
        unimplemented!("Restoring a QEMU VM")
    }

    /// Returns once the guest's shell answers, with its clock at `at`.
    async fn boot(&mut self, at: SystemTime) -> Result<(), Fault> {
        match self.state {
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
            &mut self.files,
        )
        .spawn()?;
        let (qmp, qemu) = Qmp::start(qmp).await?;
        self.disk.track(&qmp).await?;
        let mut shell = ConsoleShell::start(console).await?;
        set_clock(&mut shell, at).await?;
        self.control.channels.start(&mut shell, GUEST_LOG).await?;
        self.capabilities.start(&mut shell, GUEST_LOG).await?;

        self.state = QemuState::Running(Box::new(RunningQemu {
            child,
            pages: RamPages::zero(&ram),
            ram,
            qmp,
            shell: Arc::new(Mutex::new(shell)),
            qemu,
        }));

        Ok(())
    }

    /// Powers the guest off and waits for QEMU to exit, which leaves the disk to the drive.
    async fn shutdown(&mut self) -> Result<(), Fault> {
        let running = self.state.running();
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

        self.state = QemuState::ShutDown;
        self.disk.drive.set_online(false);

        Ok(())
    }

    /// Pauses the VM and returns its save. The VM stays paused until `resume`.
    async fn checkpoint_and_pause(&mut self) -> Result<SaveManifest, Fault> {
        // Copying the last save's images first leaves the pause only what changed since.
        let mut copy = None;
        if let Some(previous) = &self.previous {
            copy = Some(previous.disk.copy(&mut self.files).await?);
        }
        let running = self.state.running();
        let previous_ram = self.previous.as_ref().map(|previous| &previous.ram);
        let ram = RamImage::next(previous_ram, self.spec.ram_bytes(), &mut self.files).await?;

        running.qmp.execute(Stop {}).await?;
        let disk = self.disk.save(copy, &running.qmp, &mut self.files).await?;
        running.pages.save(&running.ram, &ram, &self.files).await?;
        let devices = self.files.new_file(FileKind::DeviceState);
        migration::save_devices(&running.qmp, &self.files.path(&devices)).await?;

        self.previous = Some(SaveImages {
            disk: disk.clone(),
            ram: ram.clone(),
        });

        Ok(SaveManifest {
            disk,
            ram,
            devices,
            spec: self.spec.clone(),
            qemu: running.qemu,
            platform: self.platform.clone(),
            capabilities: self.capabilities.save(),
        })
    }

    /// Resumes the paused VM, with the guest's clock set to `at`.
    async fn resume(&mut self, at: SystemTime) -> Result<(), Fault> {
        let running = self.state.running();
        running.qmp.execute(Cont {}).await?;

        let mut shell = running.shell.lock().await;

        set_clock(&mut *shell, at).await
    }

    async fn metadata(&self) -> Result<DomainMetadata, Fault> {
        let QemuState::Running(running) = &self.state else {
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
