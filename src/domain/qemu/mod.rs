//! A QEMU machine you boot, run commands in, checkpoint and restore. It's the only type outside
//! this module anyone uses.

#[cfg(test)]
mod tests;

mod command;
mod disk;
mod files;
mod image;
mod qmp;
mod ram;
mod save;
mod shell;
mod spec;

use std::{os::fd::OwnedFd, path::Path, time::SystemTime};

use tokio::{net::UnixStream, process::Child};

pub(crate) use self::files::VmFiles;
pub(super) use self::shell::{GuestCommand, GuestShell};
use self::{
    command::QemuCommand,
    disk::Disk,
    files::{FileKind, FileName},
    image::Image,
    qmp::{Cont, Qmp, Stop},
    ram::{GuestRam, RamImage, RamPages},
    save::{QemuVersion, SaveImages, SaveManifest, migration},
    spec::QemuSpec,
};
use super::{
    Domain, Fault, GuestFault,
    capabilities::GuestTools,
    channel::{ChannelEnd, ChannelName, ChannelPositions, Channels, vsock::VsockListener},
};

/// A QEMU machine.
struct QemuVm {
    child: Child,
    ram: GuestRam,
    qmp: Qmp,
    channels: Channels,
    shell: GuestShell,
    guest_tools: GuestTools,
    disks: [Disk; 2],
    /// The image's seed, copied in at boot.
    seed: FileName,
    pages: RamPages,
    /// The last save's images, which the next save starts from.
    previous: Option<SaveImages>,
    spec: QemuSpec,
    files: VmFiles,
    qemu: QemuVersion,
    platform: String,
}

impl Domain for QemuVm {
    type Spec = QemuSpec;
    type Image = Image;
    type Save = SaveManifest;

    /// Ready means the guest's shell answers.
    async fn boot(
        spec: &QemuSpec,
        image: &Image,
        archive: Option<&Path>,
        mut files: VmFiles,
        at: SystemTime,
    ) -> Result<QemuVm, Fault> {
        let ram = GuestRam::create(spec.ram_bytes()).map_err(Fault::Haas)?;
        let disks = Disk::create(image, archive, spec.disk_bytes(), &mut files).await?;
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
        let mut shell = GuestShell::start(console).await.map_err(Fault::Guest)?;
        shell.set_clock(at).await.map_err(Fault::Guest)?;
        GuestTools::install(&mut shell)
            .await
            .map_err(Fault::Guest)?;
        let guest_tools = GuestTools::start(&mut shell, channels.end(GuestTools::channel()))
            .await
            .map_err(Fault::Guest)?;

        Ok(QemuVm {
            child,
            pages: RamPages::zero(&ram),
            ram,
            qmp,
            channels,
            shell,
            guest_tools,
            disks,
            seed,
            previous: None,
            spec: spec.clone(),
            files,
            qemu,
            platform: image.metadata.platform.clone(),
        })
    }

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
        let guest_tools = GuestTools::attach(
            channels.end(GuestTools::channel()),
            save.guest_tools.clone(),
        );

        Ok(QemuVm {
            child,
            pages: RamPages::of(&ram).await.map_err(Fault::Haas)?,
            ram,
            qmp,
            channels,
            shell: GuestShell::attach(console),
            guest_tools,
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

    async fn checkpoint(&mut self) -> Result<SaveManifest, Fault> {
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
            guest_tools: self.guest_tools.save(),
        })
    }

    async fn resume(&mut self, at: SystemTime) -> Result<(), Fault> {
        self.qmp.execute(Cont {}).await?;

        self.shell.set_clock(at).await.map_err(Fault::Guest)
    }

    async fn exited(&mut self) -> GuestFault {
        unimplemented!()
    }

    async fn kill(mut self) {
        self.child.kill().await.expect("QEMU can be killed");
    }
}

impl QemuVm {
    /// A channel the spec names.
    fn channel(&self, name: ChannelName) -> ChannelEnd {
        self.channels.end(name)
    }
}

/// Our end of a socket pair, and QEMU's as an fd for it to inherit.
fn socket_pair() -> (UnixStream, OwnedFd) {
    let (ours, qemus) = UnixStream::pair().expect("A socket pair can be made");
    let qemus = qemus
        .into_std()
        .expect("A socket pair's end can be handed on");

    (ours, OwnedFd::from(qemus))
}
