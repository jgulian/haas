//! Prepare a verified Alpine qcow2 base, cloud-init seed and SSH identity.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tokio::process::Command;

use super::process::checked;
use crate::workspace::{
    helpers::{publish, sync_file},
    layout::{
        GUEST_WORKSPACE, IMAGE_DISK, IMAGE_IDENTITY, IMAGE_METADATA, IMAGE_SEED, WORKSPACE_LABEL,
    },
};

const URL: &str = "https://dl-cdn.alpinelinux.org/alpine/v3.24/releases/cloud/generic_alpine-3.24.1-x86_64-bios-cloudinit-r0.qcow2";
const SHA512: &str = "8d756f6fc7653daa4fb4e2e213d8a66007bcb1e5a846e28891af62c47b90685c694486c2746099ad99e9e8f5278db76b69d11dfe1e9361aa4c8406df16929a9c";

const GUEST_SETUP: &str = include_str!("network-setup.sh");

/// The SSH user's uid and gid, which own the workspace disk's files.
pub(super) const GUEST_UID: u32 = 1001;
pub(super) const GUEST_GID: u32 = 1001;

/// Static guest information stored beside the source qcow2.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImageMetadata {
    pub platform: String,
}

impl ImageMetadata {
    pub async fn read(disk: &Path) -> Result<Self> {
        let path = disk
            .parent()
            .context("Image disk needs a parent directory")?
            .join(IMAGE_METADATA);
        let bytes = tokio::fs::read(&path)
            .await
            .with_context(|| format!("Read image metadata: {}", path.display()))?;
        let metadata: Self = serde_json::from_slice(&bytes).context("Parse image metadata")?;
        ensure!(
            !metadata.platform.is_empty(),
            "Image platform cannot be empty"
        );

        Ok(metadata)
    }
}

#[derive(Debug)]
pub struct Image {
    pub disk: PathBuf,
    pub seed: PathBuf,
    pub identity_file: PathBuf,
}

impl Image {
    /// The files of a prepared image directory.
    pub fn in_directory(directory: &Path) -> Self {
        Self {
            disk: directory.join(IMAGE_DISK),
            seed: directory.join(IMAGE_SEED),
            identity_file: directory.join(IMAGE_IDENTITY),
        }
    }
}

/// Creates a new directory; never overwrites an existing image or identity.
/// The QEMU backend requires the qemu-guest-agent this image starts on
/// `org.qemu.guest_agent.0` to freeze filesystems for checkpoints, and mounts the ext4
/// filesystem labelled `workspace` at /workspace. Workspace disks and file tools on
/// hibernated workspaces need mkfs.ext4 and debugfs (e2fsprogs) on the host PATH.
/// Requires curl, sha512sum, qemu-img, ssh-keygen and cloud-localds on PATH.
pub async fn alpine(directory: impl AsRef<Path>) -> Result<Image> {
    let destination = directory.as_ref();
    ensure!(!destination.exists(), "image destination already exists");
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = tokio::fs::canonicalize(parent)
        .await
        .context("image parent must exist")?;

    let destination = parent.join(
        destination
            .file_name()
            .context("image destination needs a name")?,
    );
    let staging = tempfile::Builder::new()
        .prefix(".qemu-image-")
        .tempdir_in(&parent)?;

    let directory = staging.path().to_path_buf();

    let download = directory.join("download.partial");
    checked(
        Command::new("curl")
            .args(["--fail", "--location", "--retry", "2", "--output"])
            .arg(&download)
            .arg(URL),
    )
    .await?;

    let hash = Command::new("sha512sum").arg(&download).output().await?;
    ensure!(
        hash.status.success()
            && String::from_utf8_lossy(&hash.stdout)
                .split_whitespace()
                .next()
                == Some(SHA512),
        "Alpine image checksum mismatch"
    );

    let files = Image::in_directory(&directory);
    let disk = files.disk;
    tokio::fs::rename(download, &disk).await?;
    checked(
        Command::new("qemu-img")
            .args(["resize", "-f", "qcow2"])
            .arg(&disk)
            .arg("16G"),
    )
    .await?;

    let identity_file = files.identity_file;
    checked(
        Command::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-f"])
            .arg(&identity_file),
    )
    .await?;

    let public = tokio::fs::read_to_string(identity_file.with_extension("pub")).await?;
    let data = format!(
        r#"#cloud-config
users:
  - name: haas
    uid: {uid}
    shell: /bin/sh
    lock_passwd: false
    hashed_passwd: '*'
    ssh_authorized_keys:
      - {public_key}
ssh_pwauth: false
# Like bootcmd, mounts runs before cloud-init creates the SSH user.
mounts:
  - [LABEL={label}, {mount}, ext4, "defaults,nofail", "0", "2"]
# bootcmd runs before cloud-init creates the SSH user, so SSH readiness implies a running agent.
bootcmd:
  - [apk, add, qemu-guest-agent]
  - [rc-update, add, qemu-guest-agent, default]
  - [rc-service, qemu-guest-agent, start]
packages:
  - git
  - iproute2
ssh_genkeytypes: [ed25519]
disable_root: true
write_files:
  - path: /etc/doas.d/haas.conf
    permissions: '0600'
    content: |
      permit nopass haas as root
  - path: /etc/local.d/haas-network.start
    permissions: '0755'
    content: |
{network_setup}
runcmd:
  - [rc-update, add, local, default]
  - [/etc/local.d/haas-network.start]
"#,
        public_key = public.trim(),
        uid = GUEST_UID,
        label = WORKSPACE_LABEL,
        mount = GUEST_WORKSPACE,
        network_setup = GUEST_SETUP
            .lines()
            .map(|line| format!("      {line}\n"))
            .collect::<String>(),
    );

    tokio::fs::write(directory.join("user-data"), data).await?;
    tokio::fs::write(
        directory.join(IMAGE_METADATA),
        serde_json::to_vec_pretty(&ImageMetadata {
            platform: "linux".into(),
        })?,
    )
    .await?;
    tokio::fs::write(
        directory.join("meta-data"),
        "instance-id: haas-qemu\nlocal-hostname: haas-vm\n",
    )
    .await?;

    let seed = files.seed;
    checked(
        Command::new("cloud-localds")
            .arg(&seed)
            .arg(directory.join("user-data"))
            .arg(directory.join("meta-data")),
    )
    .await?;
    tokio::fs::set_permissions(&disk, std::os::unix::fs::PermissionsExt::from_mode(0o444)).await?;

    for entry in std::fs::read_dir(&directory)? {
        sync_file(entry?.path()).await?;
    }

    sync_file(&directory).await?;

    publish(&directory, &destination)?;
    sync_file(&parent).await?;

    Ok(Image::in_directory(&destination))
}
