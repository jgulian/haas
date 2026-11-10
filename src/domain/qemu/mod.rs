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

use std::{path::Path, sync::Arc, time::SystemTime};

use serde_json::Value;
use tokio::{process::Child, sync::Mutex};

use self::{
    command::QemuCommand,
    disk::Disk,
    files::{FileKind, VmFiles},
    image::Image,
    qmp::{Cont, Qmp, Quit, Stop},
    ram::{GuestRam, RamImage, RamPages},
    save::{QemuVersion, SaveImages, migration},
};
pub(crate) use self::{
    save::SaveManifest,
    specification::{QemuSpecification, Resources},
};
use super::{
    Domain, DomainControl, DomainDrive, DomainFault, Fault, GuestFault,
    capabilities::{Capabilities, Capability},
    channel::{Channels, CheckpointedReceiver, CheckpointedSender, vsock::VsockListener},
    disk::Drive,
    set_clock,
    shell::{ConsoleShell, GuestCommand, GuestShell},
    socket_pair,
};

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
    /// Pauses the VM and returns its save. The VM stays paused until `resume`.
    pub(crate) async fn checkpoint(&mut self) -> Result<SaveManifest, Fault> {
        // Copying the last save's images first leaves the pause only what changed since.
        let mut copy = None;
        if let Some(previous) = &self.previous {
            copy = Some(
                previous
                    .disk
                    .copy(&mut self.files)
                    .await
                    .map_err(Fault::Haas)?,
            );
        }
        let running = self.state.running();
        let previous_ram = self.previous.as_ref().map(|previous| &previous.ram);
        let ram = RamImage::next(previous_ram, self.spec.ram_bytes(), &mut self.files)
            .await
            .map_err(Fault::Haas)?;

        running.qmp.execute(Stop {}).await?;
        let disk = self.disk.save(copy, &running.qmp, &mut self.files).await?;
        running
            .pages
            .save(&running.ram, &ram, &self.files)
            .await
            .map_err(Fault::Haas)?;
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
    pub(crate) async fn resume(&mut self, at: SystemTime) -> Result<(), Fault> {
        let running = self.state.running();
        running.qmp.execute(Cont {}).await?;

        let mut shell = running.shell.lock().await;

        set_clock(&mut *shell, at).await.map_err(Fault::Guest)
    }

    /// Resolves if the guest stops on its own.
    pub(crate) async fn exited(&mut self) -> GuestFault {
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
        let image = Image::open(&specification.image)
            .await
            .map_err(Fault::Haas)?;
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
        let ram = GuestRam::create(self.spec.ram_bytes()).map_err(Fault::Haas)?;
        let (vsock, connections) = VsockListener::listen().map_err(Fault::Haas)?;
        self.control.channels.route(connections);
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
        .spawn()
        .map_err(Fault::Haas)?;
        let (qmp, qemu) = Qmp::start(qmp).await?;
        self.disk.track(&qmp).await?;
        let mut shell = ConsoleShell::start(console).await.map_err(Fault::Guest)?;
        set_clock(&mut shell, at).await.map_err(Fault::Guest)?;
        Channels::install(&mut shell).await.map_err(Fault::Guest)?;
        self.capabilities
            .start(&mut shell, GUEST_LOG)
            .await
            .map_err(Fault::Guest)?;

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
            .and_then(|output| output.succeeded(&poweroff))
            .map_err(Fault::Guest)?;
        events.until(|event| event.event == "SHUTDOWN").await?;
        running.qmp.execute(Quit {}).await?;
        running.child.wait().await.map_err(|error| {
            Fault::Haas(DomainFault(format!(
                "qemu-system-x86_64: Waiting failed: {error}"
            )))
        })?;

        self.state = QemuState::ShutDown;
        self.disk.drive.set_online(false);

        Ok(())
    }

    async fn checkpoint_and_pause(&mut self) -> Result<SaveManifest, Fault> {
        unimplemented!("Checkpointing a QEMU VM")
    }

    async fn resume(&mut self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("Resuming a QEMU VM")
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
