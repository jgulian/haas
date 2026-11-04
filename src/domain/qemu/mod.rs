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
mod spec;

use std::{path::Path, sync::Arc, time::SystemTime};

use tokio::{process::Child, sync::Mutex};

pub(crate) use self::save::SaveManifest;
use self::{
    command::QemuCommand,
    disk::Disk,
    files::{FileKind, FileName, VmFiles},
    image::Image,
    qmp::{Cont, Qmp, Stop},
    ram::{GuestRam, RamImage, RamPages},
    save::{QemuVersion, SaveImages, migration},
    spec::QemuSpecification,
};
use super::{
    Domain, Fault, GuestFault,
    capabilities::{Capabilities, Capability, GuestTools},
    channel::{ChannelEnd, ChannelName, ChannelPositions, Channels, vsock::VsockListener},
    network_relay::NetworkRelay,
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
    channels: Channels,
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
    /// Loads the save, with the VM paused until `resume`.
    async fn restore(save: &SaveManifest, mut files: VmFiles) -> Result<QemuVm, Fault> {
        let ram = GuestRam::create(save.spec.ram_bytes()).map_err(Fault::Haas)?;
        save.ram.load(&ram, &files).await.map_err(Fault::Haas)?;
        let disks = [
            Disk::from_image(&save.disks[0], &mut files)
                .await
                .map_err(Fault::Haas)?,
            Disk::from_image(&save.disks[1], &mut files)
                .await
                .map_err(Fault::Haas)?,
        ];
        let (vsock, connections) = VsockListener::listen().map_err(Fault::Haas)?;
        let channels = Channels::start(connections, &save.spec.every_channel(), &save.channels);
        let (qmp, qemus_qmp) = socket_pair();
        let (console, qemus_console) = socket_pair();
        let child = QemuCommand::restore(
            &save.spec,
            &disks,
            &files.path(&save.seed),
            &ram,
            vsock.cid,
            qemus_qmp,
            qemus_console,
            &mut files,
        )
        .spawn()
        .map_err(Fault::Haas)?;
        let (qmp, qemu) = Qmp::start(qmp).await?;
        assert_eq!(
            qemu, save.qemu,
            "A save is restored by the QEMU that took it"
        );
        migration::load_devices(&qmp, &files.path(&save.devices)).await?;
        for disk in &disks {
            disk.track(&qmp).await?;
        }
        let capabilities = Capabilities::restore(&channels, save.capabilities.clone());

        Ok(QemuVm {
            child,
            pages: RamPages::of(&ram).await.map_err(Fault::Haas)?,
            ram,
            qmp,
            channels,
            shell: Arc::new(Mutex::new(ConsoleShell::attach(console))),
            capabilities,
            disks,
            seed: save.seed.clone(),
            previous: Some(SaveImages {
                disks: save.disks.clone(),
                ram: save.ram.clone(),
            }),
            spec: save.spec.clone(),
            files,
            qemu,
            platform: save.platform.clone(),
        })
    }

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
        let channels = self.channels.positions().await;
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
            channels,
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

    /// A channel the spec names.
    fn channel(&self, name: ChannelName) -> ChannelEnd {
        self.channels.end(name)
    }
}

impl Domain for QemuVm {
    type Specification = QemuSpecification;
    type Shell = ConsoleShell;

    /// Returns once the guest's shell answers, with its clock at `at` and a workspace holding
    /// the specification's archive.
    async fn boot(
        spec: &QemuSpecification,
        directory: &Path,
        at: SystemTime,
    ) -> Result<QemuVm, Fault> {
        let image = Image::open(&spec.image).await.map_err(Fault::Haas)?;
        let mut files = VmFiles::open(directory.to_path_buf(), 0);
        let ram = GuestRam::create(spec.ram_bytes()).map_err(Fault::Haas)?;
        let disks = Disk::create(
            &image,
            spec.archive.as_deref(),
            spec.disk_bytes(),
            &mut files,
        )
        .await?;
        let seed = files
            .copy(&image.seed, FileKind::Seed)
            .await
            .map_err(Fault::Haas)?;
        let (vsock, connections) = VsockListener::listen().map_err(Fault::Haas)?;
        let channels = Channels::start(
            connections,
            &spec.every_channel(),
            &ChannelPositions::default(),
        );
        let (qmp, qemus_qmp) = socket_pair();
        let (console, qemus_console) = socket_pair();
        let child = QemuCommand::boot(
            spec,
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
        let mut capabilities = Capabilities::default();
        capabilities.add_guest_tools(GuestTools::attach(
            channels.end(GuestTools::channel()),
            None,
        ));
        capabilities.add_network_relay(NetworkRelay::attach(
            channels.end(NetworkRelay::channel()),
            None,
        ));
        capabilities
            .install(&mut shell)
            .await
            .map_err(Fault::Guest)?;
        capabilities
            .start(&mut shell, GUEST_LOG)
            .await
            .map_err(Fault::Guest)?;

        Ok(QemuVm {
            child,
            pages: RamPages::zero(&ram),
            ram,
            qmp,
            channels,
            shell: Arc::new(Mutex::new(shell)),
            capabilities,
            disks,
            seed,
            previous: None,
            spec: spec.clone(),
            files,
            qemu,
            platform: image.metadata.platform.clone(),
        })
    }

    fn shell(&self) -> Arc<Mutex<ConsoleShell>> {
        self.shell.clone()
    }

    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    async fn kill(self) {
        QemuVm::kill(self).await;
    }
}
