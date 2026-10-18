//! Guest images: what a VM first boots from. Each is built on demand from a [`Recipe`] into an
//! [`VmImageCache`] root, in a directory named by the recipe's ID, so a change to a recipe or to how
//! it builds always builds a new image instead of reusing a stale one. `recipe` holds the
//! values and what they render; this module runs the build. Start at [`VmImageCache::ensure`].
//!
//! ```text
//! <root>/
//!   <id>/                  one built image
//!     base.qcow2           OS disk: baked, or an overlay on its parent's for a user-defined image
//!     seed.img             cloud-init seed, holding the SSH key's public half
//!     id_ed25519           SSH private key
//!     metadata.json        ImageMetadata
//!   .downloads/<sha256>    cloud images, by checksum
//!   .build-XXXXXX/         an image being built, published as <id>/ when done
//!   .lock                  held by whoever builds or prunes
//! ```
mod recipe;
#[cfg(test)]
mod tests;

use std::{
    fs::File,
    io::{ErrorKind, Read},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

use super::{
    Accelerator, Qemu, disk,
    host::checked,
    layout::{DiskFiles, IMAGE_DISK, IMAGE_IDENTITY, IMAGE_SEED},
};
use crate::{
    capabilities::{CapabilityHandles, CapabilityProvider},
    vm::{
        fs::{publish, sync_file},
        quote,
    },
};

pub use recipe::{Base, Recipe};

/// The name of an image's metadata file, beside its disk.
const METADATA: &str = "metadata.json";

const DOWNLOADS: &str = ".downloads";

const STAGING_PREFIX: &str = ".build-";

const LOCK: &str = ".lock";

/// Bounds a bake: booting the image, installing packages and running a recipe's script.
const BAKE_TIMEOUT: Duration = Duration::from_secs(1800);

/// The files of a built image.
#[derive(Debug)]
pub struct VmImage {
    pub disk: PathBuf,
    pub seed: PathBuf,
    pub identity_file: PathBuf,
}

/// What the host needs to know about the guest an image boots, stored beside its disk.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageMetadata {
    /// The guest's OS, as harnesses are told it.
    pub platform: String,
    /// The command the guest user puts before another to run it as root, without a password.
    pub root: String,
    /// What the image was built from. The image is current while this recipe's ID is still its
    /// directory's name.
    pub recipe: Recipe,
}

/// A host's built images, one directory per ID under its root, each built the first time it is
/// needed. Images are never changed once built: a VM copies its image's disk when it spawns,
/// and never reads the image again.
///
/// # Assumptions
/// - Only this type writes under the root.
pub struct VmImageCache {
    root: PathBuf,
}

impl VmImage {
    fn in_directory(directory: &Path) -> Self {
        Self {
            disk: directory.join(IMAGE_DISK),
            seed: directory.join(IMAGE_SEED),
            identity_file: directory.join(IMAGE_IDENTITY),
        }
    }
}

impl ImageMetadata {
    /// Reads the metadata beside `disk`.
    ///
    /// # Errors
    /// - The file is missing, unreadable or not metadata.
    pub async fn read(disk: &Path) -> Result<Self> {
        let path = disk
            .parent()
            .context("Image disk needs a parent directory")?
            .join(METADATA);
        let bytes = tokio::fs::read(&path)
            .await
            .with_context(|| format!("Read image metadata: {}", path.display()))?;

        serde_json::from_slice(&bytes).context("Parse image metadata")
    }
}

impl VmImageCache {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The image `recipe` describes, built first, along with its parent, when this root lacks
    /// it. Building takes minutes and runs one at a time on a root; a VM that bakes it runs with
    /// `accelerator` and the default capabilities from `capability_provider`, whose network admits every
    /// connection.
    ///
    /// # Errors
    /// - The root can't be created or locked, or a file system operation fails.
    /// - The download fails or doesn't match its checksum; `curl`, `qemu-img`, `ssh-keygen` or
    ///   `cloud-localds` fail.
    /// - The VM fails to start or answer, the bake script fails, the image doesn't meet the
    ///   guest contract, or the bake outlives [`BAKE_TIMEOUT`].
    ///
    /// A failed build leaves no image; the next call starts it again.
    pub async fn ensure(
        &self,
        recipe: &Recipe,
        capability_provider: &CapabilityProvider,
        accelerator: Accelerator,
    ) -> Result<VmImage> {
        let id = recipe.id();
        let directory = self.root.join(&id);
        if tokio::fs::try_exists(&directory).await? {
            return Ok(VmImage::in_directory(&directory));
        }

        let parent = match recipe.parent() {
            Some(parent) => {
                Some(Box::pin(self.ensure(&parent, capability_provider, accelerator)).await?)
            }
            None => None,
        };
        tokio::fs::create_dir_all(&self.root)
            .await
            .context("Create the image root")?;
        let _lock = self.lock().await?;
        if tokio::fs::try_exists(&directory).await? {
            return Ok(VmImage::in_directory(&directory));
        }

        self.remove_staging().await?;
        let staging = tempfile::Builder::new()
            .prefix(STAGING_PREFIX)
            .tempdir_in(&self.root)?;
        tracing::info!("Building image {id} from {recipe:?}");
        self.build(
            recipe,
            &id,
            parent.as_ref(),
            staging.path(),
            capability_provider,
            accelerator,
        )
        .await?;
        publish(&staging.keep(), &directory)?;
        sync_file(&self.root).await?;

        Ok(VmImage::in_directory(&directory))
    }

    /// Removes every image no longer current for its own recipe, every download no base uses,
    /// and whatever interrupted builds left, and returns the removed paths. A VM never reads
    /// its image after it spawns, so this is safe while VMs run.
    ///
    /// # Errors
    /// - The root can't be locked or listed, an image's metadata can't be read, or a removal
    ///   fails.
    pub async fn prune(&self) -> Result<Vec<PathBuf>> {
        let _lock = self.lock().await?;
        let mut removed = self.remove_staging().await?;
        let mut entries = tokio::fs::read_dir(&self.root).await?;
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name();
            let name = name.to_str().context("Image root names are UTF-8")?;
            if name.starts_with('.') {
                continue;
            }

            let metadata = ImageMetadata::read(&VmImage::in_directory(&entry.path()).disk).await?;
            if metadata.recipe.id() != name {
                tokio::fs::remove_dir_all(entry.path()).await?;
                removed.push(entry.path());
            }
        }

        let downloads = self.root.join(DOWNLOADS);
        let mut entries = match tokio::fs::read_dir(&downloads).await {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(removed),
            entries => entries?,
        };
        while let Some(entry) = entries.next_entry().await? {
            let used = Base::value_variants()
                .iter()
                .any(|base| entry.file_name() == base.sha256());
            if !used {
                tokio::fs::remove_file(entry.path()).await?;
                removed.push(entry.path());
            }
        }

        Ok(removed)
    }

    /// Waits for, then holds, the root's lock until the returned file is dropped.
    async fn lock(&self) -> Result<File> {
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.root.join(LOCK))
            .context("Open the image root's lock")?;

        tokio::task::spawn_blocking(move || file.lock().map(|()| file))
            .await
            .expect("locking a file does not panic")
            .context("Lock the image root")
    }

    /// Removes what interrupted builds left.
    ///
    /// # Assumptions
    /// - The caller holds the lock, so no build is running.
    async fn remove_staging(&self) -> Result<Vec<PathBuf>> {
        let mut removed = Vec::new();
        let mut entries = tokio::fs::read_dir(&self.root).await?;
        while let Some(entry) = entries.next_entry().await? {
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with(STAGING_PREFIX)
            {
                tokio::fs::remove_dir_all(entry.path()).await?;
                removed.push(entry.path());
            }
        }

        Ok(removed)
    }

    /// Builds the image `recipe` describes, whose ID is `id`, in the empty directory
    /// `staging`, on `parent`'s image for a user-defined image.
    ///
    /// # Steps
    /// 1. Make the SSH key, the seed and the metadata.
    /// 2. Boot the source disk: the base's cloud image grown to the disk size, or the parent's
    ///    disk. Run the bake script as root, check the guest contract, flush and stop it.
    /// 3. Keep the VM's OS disk as the image's: a copy of the source for a base image, an
    ///    overlay on the parent's disk for a user-defined image.
    async fn build(
        &self,
        recipe: &Recipe,
        id: &str,
        parent: Option<&VmImage>,
        staging: &Path,
        capability_provider: &CapabilityProvider,
        accelerator: Accelerator,
    ) -> Result<()> {
        let image = VmImage::in_directory(staging);
        checked(
            Command::new("ssh-keygen")
                .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                .arg(&image.identity_file),
        )
        .await?;
        let public = tokio::fs::read_to_string(image.identity_file.with_extension("pub")).await?;
        let seed = staging.join("seed");
        tokio::fs::create_dir(&seed).await?;
        tokio::fs::write(seed.join("user-data"), recipe.user_data(public.trim())).await?;
        tokio::fs::write(seed.join("meta-data"), recipe::meta_data(id)).await?;
        tokio::fs::write(seed.join("network-config"), recipe::network_config()).await?;
        checked(
            Command::new("cloud-localds")
                .arg("--network-config")
                .arg(seed.join("network-config"))
                .arg(&image.seed)
                .arg(seed.join("user-data"))
                .arg(seed.join("meta-data")),
        )
        .await?;
        tokio::fs::remove_dir_all(&seed).await?;
        let metadata = ImageMetadata {
            platform: "linux".into(),
            root: recipe.root().into(),
            recipe: recipe.clone(),
        };
        tokio::fs::write(
            staging.join(METADATA),
            serde_json::to_vec_pretty(&metadata)?,
        )
        .await?;

        let source = match parent {
            Some(parent) => parent.disk.clone(),
            None => {
                let source = staging.join("source.qcow2");
                let download = self.download(recipe.base).await?;
                disk::convert(&download, Some("qcow2"), "qcow2", &source).await?;
                disk::resize(&source, "qcow2", recipe::DISK_SIZE).await?;
                source
            }
        };
        let vm_directory = staging.join("vm");
        tokio::fs::create_dir(&vm_directory).await?;
        let mut builder = Qemu::builder(&source);
        if parent.is_some() {
            builder = builder.overlay();
        }
        let vm = builder
            .seed(&image.seed)
            .identity(&image.identity_file)
            .accelerator(accelerator)
            .spawn(
                None,
                &vm_directory,
                1,
                capability_provider,
                &CapabilityHandles::default(),
            )
            .await?;
        let baked = timeout(BAKE_TIMEOUT, bake(vm, recipe))
            .await
            .context("Baking the image timed out")?;
        baked?;

        let os = DiskFiles::of(&vm_directory).file(&DiskFiles::os(1, 1));
        if let Some(parent) = recipe.parent() {
            // The overlay names its parent by absolute path; published images name it beside
            // their own directory, so the root can move.
            disk::rebase(&os, &format!("../{}/{IMAGE_DISK}", parent.id())).await?;
        }
        tokio::fs::rename(&os, &image.disk).await?;
        tokio::fs::set_permissions(&image.disk, PermissionsExt::from_mode(0o444)).await?;
        tokio::fs::remove_dir_all(&vm_directory).await?;
        if parent.is_none() {
            tokio::fs::remove_file(&source).await?;
        }

        let mut entries = tokio::fs::read_dir(staging).await?;
        while let Some(entry) = entries.next_entry().await? {
            sync_file(entry.path()).await?;
        }
        sync_file(staging).await
    }

    /// The cloud image `base` starts from, downloaded the first time and kept by checksum.
    ///
    /// # Assumptions
    /// - The caller holds the lock.
    ///
    /// # Errors
    /// - `curl` fails, the download doesn't match its checksum, or a file system operation
    ///   fails. Nothing is kept.
    async fn download(&self, base: Base) -> Result<PathBuf> {
        let downloads = self.root.join(DOWNLOADS);
        let path = downloads.join(base.sha256());
        if tokio::fs::try_exists(&path).await? {
            return Ok(path);
        }

        tokio::fs::create_dir_all(&downloads).await?;
        let partial = downloads.join(format!("{}.partial", base.sha256()));
        checked(
            Command::new("curl")
                .args(["--fail", "--silent", "--show-error", "--location"])
                .args(["--retry", "2", "--output"])
                .arg(&partial)
                .arg(base.url()),
        )
        .await
        .with_context(|| format!("Download {}", base.url()))?;
        let file = partial.clone();
        let digest = tokio::task::spawn_blocking(move || sha256(&file))
            .await
            .expect("hashing a file does not panic")?;
        if digest != base.sha256() {
            tokio::fs::remove_file(&partial).await?;
            bail!("{} has SHA-256 {digest}, not {}", base.url(), base.sha256());
        }

        tokio::fs::rename(&partial, &path).await?;
        sync_file(&downloads).await?;

        Ok(path)
    }
}

/// Bakes `recipe` into the freshly booted `vm`, then stops it, whether or not the bake
/// succeeded.
///
/// # Errors
/// - The bake script fails, the image doesn't meet the guest contract,
///   or stopping the VM fails; a failure to stop is attached to an earlier failure.
async fn bake(vm: Qemu, recipe: &Recipe) -> Result<()> {
    let baked = async {
        // A cloud image has no guest agent yet, so this waits for SSH alone, which the caller's
        // timeout bounds.
        while !vm.guest().ready().await {
            sleep(Duration::from_secs(1)).await;
        }
        let command = format!(
            "cloud-init status --wait >/dev/null; {} -n sh -c {}",
            recipe.root(),
            quote(&recipe.bake())
        );
        let output = vm
            .guest()
            .exec_with_input(&command, &[], Some(BAKE_TIMEOUT))
            .await?;
        ensure!(
            output.success(),
            "The bake script exited with {}:\n{}{}",
            output.exit_code,
            output.stdout,
            output.stderr
        );
        let output = vm.guest().exec(&recipe.contract_check()).await?;
        ensure!(
            output.success(),
            "The image doesn't meet the guest contract:\n{}",
            output.stderr
        );
        vm.time()
            .await
            .context("The image's guest agent doesn't answer")?;
        let output = vm.guest().exec("sync").await?;
        ensure!(output.success(), "sync failed: {}", output.stderr);

        anyhow::Ok(())
    }
    .await;
    let killed = vm.kill().await;

    match (baked, killed) {
        (Err(error), Err(kill)) => {
            Err(error.context(format!("Then stopping the VM failed: {kill:#}")))
        }
        (baked, killed) => baked.and(killed),
    }
}

/// The SHA-256 of the file at `path`, in hex.
fn sha256(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0; 1 << 20];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }

    Ok(format!("{:x}", hasher.finalize()))
}
