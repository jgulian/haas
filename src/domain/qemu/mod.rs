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

use tokio::{process::Child, sync::Mutex};

use self::{
    command::QemuCommand,
    disk::Disk,
    files::{FileKind, FileName, VmFiles},
    image::Image,
    qmp::{Cont, Qmp, Stop},
    ram::{GuestRam, RamImage, RamPages},
    save::{QemuVersion, SaveImages, migration},
};
pub(crate) use self::{
    save::SaveManifest,
    specification::{QemuSpecification, Resources},
};
use super::{
    Domain, Fault, GuestFault,
    capabilities::{Capabilities, Capability},
    channel::{Channels, vsock::VsockListener},
    set_clock,
    shell::ConsoleShell,
    socket_pair,
};

const GUEST_LOG: &str = "/dev/ttyS0";

/// A QEMU machine.
pub(crate) struct QemuVm {
    child: Child,
    ram: GuestRam,
    qmp: Qmp,
    _channels: Channels,
    shell: Arc<Mutex<ConsoleShell>>,
    capabilities: Capabilities,
    disks: [Disk; 2],
    /// The image's seed, copied in at boot.
    seed: FileName,
    pages: RamPages,
    /// The last save's images, which the next save starts from.
    previous: Option<SaveImages>,
    spec: QemuSpecification,
    files: VmFiles,
    qemu: QemuVersion,
    platform: String,
}

impl QemuVm {
    /// Pauses the VM and returns its save. The VM stays paused until `resume`.
    pub(crate) async fn checkpoint(&mut self) -> Result<SaveManifest, Fault> {
        // Copying the last save's images first leaves the pause only what changed since.
        let mut copies = [None, None];
        if let Some(previous) = &self.previous {
            for (copy, image) in copies.iter_mut().zip(&previous.disks) {
                *copy = Some(image.copy(&mut self.files).await.map_err(Fault::Haas)?);
            }
        }
        let previous_ram = self.previous.as_ref().map(|previous| &previous.ram);
        let ram = RamImage::next(previous_ram, self.spec.ram_bytes(), &mut self.files)
            .await
            .map_err(Fault::Haas)?;

        self.qmp.execute(Stop {}).await?;
        let [os_copy, workspace_copy] = copies;
        let disks = [
            self.disks[0]
                .save(os_copy, &self.qmp, &mut self.files)
                .await?,
            self.disks[1]
                .save(workspace_copy, &self.qmp, &mut self.files)
                .await?,
        ];
        self.pages
            .save(&self.ram, &ram, &self.files)
            .await
            .map_err(Fault::Haas)?;
        let devices = self.files.new_file(FileKind::DeviceState);
        migration::save_devices(&self.qmp, &self.files.path(&devices)).await?;

        self.previous = Some(SaveImages {
            disks: disks.clone(),
            ram: ram.clone(),
        });

        Ok(SaveManifest {
            disks,
            ram,
            devices,
            seed: self.seed.clone(),
            spec: self.spec.clone(),
            qemu: self.qemu,
            platform: self.platform.clone(),
            capabilities: self.capabilities.save(),
        })
    }

    /// Resumes the paused VM, with the guest's clock set to `at`.
    pub(crate) async fn resume(&mut self, at: SystemTime) -> Result<(), Fault> {
        self.qmp.execute(Cont {}).await?;

        let mut shell = self.shell.lock().await;

        set_clock(&mut *shell, at).await.map_err(Fault::Guest)
    }

    /// Resolves if the guest stops on its own.
    pub(crate) async fn exited(&mut self) -> GuestFault {
        unimplemented!()
    }

    pub(crate) async fn kill(mut self) {
        self.child.kill().await.expect("QEMU can be killed");
    }
}

impl Domain for QemuVm {
    type Specification = QemuSpecification;
    type State = SaveManifest;

    /// Returns once the guest's shell answers, with its clock at the specification's time and a
    /// workspace holding the specification's archive.
    async fn boot(
        mut specification: QemuSpecification,
        mut capabilities: Capabilities,
        directory: &Path,
    ) -> Result<QemuVm, Fault> {
        capabilities.setup(&mut specification);
        let at = specification
            .at
            .expect("A specification's time is set before boot");
        let image = Image::open(&specification.image)
            .await
            .map_err(Fault::Haas)?;
        let mut files = VmFiles::open(directory.to_path_buf(), 0);
        let ram = GuestRam::create(specification.ram_bytes()).map_err(Fault::Haas)?;
        let disks = Disk::create(
            &image,
            specification.archive.as_deref(),
            specification.disk_bytes(),
            &mut files,
        )
        .await?;
        let seed = files
            .copy(&image.seed, FileKind::Seed)
            .await
            .map_err(Fault::Haas)?;
        let (vsock, connections) = VsockListener::listen().map_err(Fault::Haas)?;
        let channels = Channels::start(connections);
        let (qmp, qemus_qmp) = socket_pair();
        let (console, qemus_console) = socket_pair();
        let child = QemuCommand::boot(
            &specification,
            &disks,
            &files.path(&seed),
            &ram,
            vsock.cid,
            qemus_qmp,
            qemus_console,
            &mut files,
        )
        .spawn()
        .map_err(Fault::Haas)?;
        let (qmp, qemu) = Qmp::start(qmp).await?;
        for disk in &disks {
            disk.track(&qmp).await?;
        }
        let mut shell = ConsoleShell::start(console).await.map_err(Fault::Guest)?;
        set_clock(&mut shell, at).await.map_err(Fault::Guest)?;
        Channels::install(&mut shell).await.map_err(Fault::Guest)?;
        capabilities
            .start(&channels, &specification.channels, &mut shell, GUEST_LOG)
            .await
            .map_err(Fault::Guest)?;

        Ok(QemuVm {
            child,
            pages: RamPages::zero(&ram),
            ram,
            qmp,
            _channels: channels,
            shell: Arc::new(Mutex::new(shell)),
            capabilities,
            disks,
            seed,
            previous: None,
            spec: specification,
            files,
            qemu,
            platform: image.metadata.platform.clone(),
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

    async fn checkpoint_and_pause(&mut self) -> Result<SaveManifest, Fault> {
        unimplemented!("Checkpointing a QEMU VM")
    }

    async fn resume(&mut self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("Resuming a QEMU VM")
    }

    fn get_capability<C: Capability>(&self) -> Option<&C> {
        self.capabilities.get()
    }

    async fn kill(self) {
        QemuVm::kill(self).await;
    }
}
