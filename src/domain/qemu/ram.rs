//! The guest's RAM as a shared memfd, finding the pages that changed since the last save, and the
//! image each save keeps of it.

use std::{
    fs::{File, OpenOptions},
    io, mem,
    num::NonZero,
    os::{fd::OwnedFd, unix::fs::FileExt},
    path::{Path, PathBuf},
    thread,
};

use rustix::fs::{MemfdFlags, memfd_create};
use serde::{Deserialize, Serialize};
use tokio::task::spawn_blocking;

use super::{
    command::FdTable,
    files::{FileKind, FileName, VmFiles, copy_data},
};
use crate::domain::HaasDomainFault;

/// The host's page size, in which QEMU maps a memfd's RAM.
const PAGE: usize = 4096;

/// How many pages are read or written at once.
const CHUNK_PAGES: usize = 256;

/// The guest's RAM, a memfd QEMU maps shared.
pub(super) struct GuestRam {
    memfd: File,
    bytes: u64,
}

impl GuestRam {
    pub(super) fn create(bytes: u64) -> Result<GuestRam, HaasDomainFault> {
        let failed = |error| HaasDomainFault::Files {
            path: PathBuf::from(format!("memfd:{MEMFD}")),
            error,
        };
        let memfd = File::from(
            memfd_create(MEMFD, MemfdFlags::CLOEXEC).map_err(|errno| failed(errno.into()))?,
        );
        memfd.set_len(bytes).map_err(failed)?;

        Ok(GuestRam { memfd, bytes })
    }

    pub(super) fn backend(&self, fds: &mut FdTable) -> Vec<String> {
        let memfd = OwnedFd::from(self.memfd.try_clone().expect("The memfd can be duplicated"));
        let fd = fds.add(memfd);

        vec![
            "-object".into(),
            format!(
                "memory-backend-file,id={BACKEND},size={},mem-path=/proc/self/fd/{fd},share=on",
                self.bytes
            ),
            "-machine".into(),
            format!("memory-backend={BACKEND}"),
        ]
    }
}

/// The memfd's name, which shows in `/proc`.
const MEMFD: &str = "haas-guest-ram";

/// QEMU's ID for the RAM's memory backend.
const BACKEND: &str = "guest-ram";

/// A hash of every page as of the last save, to find what changed.
pub(super) struct RamPages {
    hashes: Vec<u64>,
}

impl RamPages {
    /// Every page all zero, as a VM boots with.
    pub(super) fn zero(ram: &GuestRam) -> RamPages {
        let pages = usize::try_from(ram.bytes).expect("Guest RAM fits in memory") / PAGE;

        RamPages {
            hashes: vec![hash(&[0; PAGE]); pages],
        }
    }

    /// The pages of `ram` as they are now, as a restore leaves them.
    pub(super) async fn of(ram: &GuestRam) -> Result<RamPages, HaasDomainFault> {
        let mut pages = RamPages::zero(ram);
        let memfd = ram.memfd.try_clone().expect("The memfd can be duplicated");
        let mut hashes = mem::take(&mut pages.hashes);
        let (hashes, hashed) = spawn_blocking(move || {
            let hashed = changed(&memfd, &mut hashes);
            (hashes, hashed)
        })
        .await
        .expect("Hashing guest RAM doesn't panic");
        hashed.map_err(|error| HaasDomainFault::Files {
            path: PathBuf::from(format!("memfd:{MEMFD}")),
            error,
        })?;
        pages.hashes = hashes;

        Ok(pages)
    }

    /// Writes the pages of `ram` that changed since the last save into `image`, which holds the
    /// last save's RAM. Only `checkpoint` calls it, with the guest's CPUs stopped.
    pub(super) async fn save(
        &mut self,
        ram: &GuestRam,
        image: &RamImage,
        files: &VmFiles,
    ) -> Result<(), HaasDomainFault> {
        let memfd = ram.memfd.try_clone().expect("The memfd can be duplicated");
        let path = files.path(&image.file);
        let mut hashes = mem::take(&mut self.hashes);
        let (hashes, saved) = spawn_blocking(move || {
            let saved = write_changed(&memfd, &path, &mut hashes);
            (hashes, saved)
        })
        .await
        .expect("Saving guest RAM doesn't panic");
        self.hashes = hashes;

        saved
    }
}

/// The whole RAM as a save keeps it, as one file of the RAM's size.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct RamImage {
    pub(super) file: FileName,
}

impl RamImage {
    /// Before the pause: a copy of `previous`, or all-zero RAM of `bytes` for the first save, for
    /// `RamPages::save` to bring up to date.
    pub(super) async fn next(
        previous: Option<&RamImage>,
        bytes: u64,
        files: &mut VmFiles,
    ) -> Result<RamImage, HaasDomainFault> {
        let file = match previous {
            Some(previous) => {
                files
                    .copy(&files.path(&previous.file), FileKind::RamImage)
                    .await?
            }
            None => {
                let file = files.new_file(FileKind::RamImage);
                let path = files.path(&file);
                let failed = |error| HaasDomainFault::Files {
                    path: path.clone(),
                    error,
                };
                File::create_new(&path)
                    .and_then(|image| image.set_len(bytes))
                    .map_err(failed)?;
                file
            }
        };

        Ok(RamImage { file })
    }

    /// Fills `ram`, all zero before, with the image.
    pub(super) async fn load(
        &self,
        ram: &GuestRam,
        files: &VmFiles,
    ) -> Result<(), HaasDomainFault> {
        let memfd = ram.memfd.try_clone().expect("The memfd can be duplicated");
        let path = files.path(&self.file);
        spawn_blocking(move || {
            let failed = |error| HaasDomainFault::Files {
                path: path.clone(),
                error,
            };
            let image = File::open(&path).map_err(failed)?;
            copy_data(&image, &memfd).map_err(failed)
        })
        .await
        .expect("Loading guest RAM doesn't panic")
    }
}

/// Consecutive pages that changed.
#[derive(Clone, Copy)]
struct Run {
    first: usize,
    pages: usize,
}

impl Run {
    fn append_to(self, runs: &mut Vec<Run>) {
        match runs.last_mut() {
            Some(last) if last.first + last.pages == self.first => last.pages += self.pages,
            _ => runs.push(self),
        }
    }
}

/// Hashes every page of `ram`, and copies those whose hash isn't in `hashes` into `image` at the
/// same offset, updating `hashes`.
fn write_changed(ram: &File, image: &Path, hashes: &mut [u64]) -> Result<(), HaasDomainFault> {
    let failed = |path: &Path| {
        let path = path.to_path_buf();
        move |error: io::Error| HaasDomainFault::Files { path, error }
    };
    let memfd = PathBuf::from(format!("memfd:{MEMFD}"));
    let runs = changed(ram, hashes).map_err(failed(&memfd))?;
    let image_file = OpenOptions::new()
        .write(true)
        .open(image)
        .map_err(failed(image))?;

    let mut buffer = vec![0; CHUNK_PAGES * PAGE];
    for run in runs {
        let end = run.first + run.pages;
        for start in (run.first..end).step_by(CHUNK_PAGES) {
            let pages = (end - start).min(CHUNK_PAGES);
            let chunk = &mut buffer[..pages * PAGE];
            let offset = (start * PAGE) as u64;
            ram.read_exact_at(chunk, offset).map_err(failed(&memfd))?;
            image_file
                .write_all_at(chunk, offset)
                .map_err(failed(image))?;
        }
    }

    Ok(())
}

/// The runs of pages whose hash changed, hashing on every core.
fn changed(ram: &File, hashes: &mut [u64]) -> io::Result<Vec<Run>> {
    let threads = thread::available_parallelism().map_or(1, NonZero::get);
    let share = hashes.len().div_ceil(threads).max(1);

    thread::scope(|scope| {
        let workers: Vec<_> = hashes
            .chunks_mut(share)
            .enumerate()
            .map(|(index, hashes)| scope.spawn(move || changed_from(ram, index * share, hashes)))
            .collect();
        let mut runs = Vec::new();
        for worker in workers {
            for run in worker.join().expect("Hashing RAM doesn't panic")? {
                run.append_to(&mut runs);
            }
        }

        Ok(runs)
    })
}

/// The runs of changed pages from page `first`, whose hashes are `hashes`.
fn changed_from(ram: &File, first: usize, hashes: &mut [u64]) -> io::Result<Vec<Run>> {
    let mut buffer = vec![0; CHUNK_PAGES * PAGE];
    let mut runs = Vec::new();
    let chunks = (first..).step_by(CHUNK_PAGES);
    for (start, hashes) in chunks.zip(hashes.chunks_mut(CHUNK_PAGES)) {
        let bytes = &mut buffer[..hashes.len() * PAGE];
        ram.read_exact_at(bytes, (start * PAGE) as u64)?;
        let (pages, _) = bytes.as_chunks::<PAGE>();
        for ((page, data), saved) in (start..).zip(pages).zip(hashes) {
            let hash = hash(data);
            if hash != *saved {
                *saved = hash;
                Run {
                    first: page,
                    pages: 1,
                }
                .append_to(&mut runs);
            }
        }
    }

    Ok(runs)
}

/// The first 8 bytes of a page's BLAKE3 hash.
fn hash(page: &[u8]) -> u64 {
    let digest = blake3::hash(page);
    let (first, _) = digest
        .as_bytes()
        .split_first_chunk()
        .expect("A BLAKE3 hash has 32 bytes");

    u64::from_le_bytes(*first)
}
