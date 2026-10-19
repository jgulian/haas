//! The guest's RAM, shared with QEMU, and the layers saves keep of it on the host.
//!
//! QEMU maps the guest's RAM from a memfd this process creates ([`GuestRam`]), so the host
//! reads and writes it directly. With the migration capability `x-ignore-shared`, QEMU's
//! migration leaves that RAM out of `memory.bin`, which keeps only device state and QEMU's small
//! private RAM regions, such as video memory. A save instead copies into a new layer only the
//! pages whose content changed since the previous save. Like each disk's, the live RAM's layers
//! form a chain: the first holds the pages that differ from all-zero RAM and each later one the
//! pages that changed since the one before it, so a restore applies them in order to zeroed RAM.
//!
//! A page changed when its hash differs from the one the last save recorded, so each save
//! reads and hashes all of RAM, on every core while the CPUs are stopped, but writes only the
//! changed pages.
//! - The kernel's soft-dirty bits (`/proc/<pid>/clear_refs` and `pagemap`) would find changed
//!   pages without reading RAM, but the bit lives in the page table entry, which the host drops
//!   when it reclaims a shared page. Once the guest reads the page back, its change is lost and
//!   the save silently misses it. Hashing can't miss a change, and reads RAM at memory speed.
//! - Write-protecting RAM with userfaultfd only works from inside QEMU, which uses it only for
//!   `background-snapshot`. That one, like `mapped-ram` and `multifd`, still writes all of RAM
//!   on every save, only with a shorter pause or more threads.
//!
//! A layer file holds runs of consecutive pages: a little-endian `u64` count of runs, then each
//! run's first page and length in pages as `u64`s, then every run's pages in that order.
#[cfg(test)]
mod tests;

use std::{
    fs::File,
    io::{self, Write},
    num::NonZero,
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::fs::FileExt,
    },
    path::{Path, PathBuf},
    thread,
};

use anyhow::Result;
use rustix::{
    fs::{MemfdFlags, memfd_create},
    io::{FdFlags, fcntl_setfd},
};
use tokio::{process::Command, task::spawn_blocking};
use tracing::{Span, instrument};

use super::layout::MemoryFiles;

/// The host's page size, in which QEMU maps a memfd's RAM.
const PAGE: u64 = 4096;

/// How many pages are read or written at once.
const CHUNK_PAGES: u64 = 256;

/// The QEMU object ID of the guest's RAM backend.
const BACKEND: &str = "guest-ram";

/// The guest's RAM, a memfd QEMU maps shared as the guest's memory backend, and what the
/// saved layers hold of it. It lives as long as the QEMU process that maps it.
///
/// # Assumptions
/// - `hashes` holds each page's hash as applying `layers` in order to zeroed RAM leaves it.
pub(super) struct GuestRam {
    file: File,
    /// The live chain's layers in `memory/`, first to last; empty before the first save.
    layers: Vec<String>,
    hashes: Vec<u64>,
}

impl GuestRam {
    /// All-zero RAM of `bytes`, as a VM boots with, which no layer holds yet.
    ///
    /// # Errors
    /// - The memfd can't be created or sized.
    pub(super) fn create(bytes: u64) -> Result<Self> {
        let file = File::from(memfd_create("haas-guest-ram", MemfdFlags::CLOEXEC)?);
        file.set_len(bytes)?;
        let pages = usize::try_from(bytes / PAGE).expect("guest RAM fits in the address space");

        Ok(Self {
            file,
            layers: Vec::new(),
            hashes: vec![hash(&[0; PAGE as usize]); pages],
        })
    }

    /// RAM of `bytes` holding what applying `layers` from `files` in order leaves, as a restore
    /// starts with.
    ///
    /// # Errors
    /// - The memfd can't be created, or a layer can't be read.
    #[instrument(skip_all)]
    pub(super) async fn load(bytes: u64, files: &MemoryFiles, layers: Vec<String>) -> Result<Self> {
        let mut ram = Self::create(bytes)?;
        let paths: Vec<PathBuf> = layers.iter().map(|layer| files.file(layer)).collect();
        ram.blocking(move |file, hashes| {
            for path in paths {
                apply(file, &File::open(path)?)?;
            }
            changed(file, hashes)?;

            Ok(())
        })
        .await?;
        ram.layers = layers;

        Ok(ram)
    }

    /// The live chain's layers in `memory/`, first to last.
    pub(super) fn layers(&self) -> &[String] {
        &self.layers
    }

    /// Adds to `command` the arguments that map this RAM as the guest's, through a copy of its
    /// file descriptor that only the child inherits.
    ///
    /// # Errors
    /// - The file descriptor can't be copied.
    pub(super) fn add_to(&self, command: &mut Command) -> Result<()> {
        let inherited = OwnedFd::from(self.file.try_clone()?);
        let bytes = self.hashes.len() as u64 * PAGE;
        command.args([
            "-object",
            &format!(
                "memory-backend-file,id={BACKEND},size={bytes},mem-path=/proc/self/fd/{},share=on",
                inherited.as_raw_fd()
            ),
            "-machine",
            &format!("memory-backend={BACKEND}"),
        ]);

        // Only the child clears CLOEXEC; other concurrent spawns cannot inherit this FD.
        unsafe {
            command.pre_exec(move || fcntl_setfd(&inherited, FdFlags::empty()).map_err(Into::into));
        }

        Ok(())
    }

    /// Writes the pages that changed since the last save into the new layer `name` in `files`,
    /// and adds it to the chain. The span records the layer's size as `bytes`.
    ///
    /// # Assumptions
    /// - The guest's CPUs are stopped, and nothing writes the RAM until this returns.
    ///
    /// # Errors
    /// - The RAM can't be read, or the layer can't be written.
    #[instrument(skip_all, fields(bytes))]
    pub(super) async fn save(&mut self, files: &MemoryFiles, name: String) -> Result<()> {
        let path = files.file(&name);
        let bytes = self
            .blocking(move |file, hashes| {
                let pieces: Vec<Piece> = changed(file, hashes)?
                    .into_iter()
                    .map(|run| Piece {
                        run,
                        source: file,
                        offset: run.first * PAGE,
                    })
                    .collect();

                write_layer(&path, &pieces)
            })
            .await?;
        Span::current().record("bytes", bytes);
        self.layers.push(name);

        Ok(())
    }

    /// Merges the chain into one new layer, named with `token`, once the layers after the first
    /// hold more bytes than it, so that a chain never holds much more than twice the RAM its
    /// first layer does, and a restore reads no more than that. The merge reads only the layer
    /// files, so the guest may run meanwhile.
    ///
    /// # Errors
    /// - The layers can't be read, or the merged one can't be written.
    pub(super) async fn compact(&mut self, files: &MemoryFiles, token: i64) -> Result<()> {
        let mut sizes = Vec::new();
        for layer in &self.layers {
            sizes.push(tokio::fs::metadata(files.file(layer)).await?.len());
        }
        let [first, later @ ..] = sizes.as_slice() else {
            return Ok(());
        };
        if later.iter().sum::<u64>() <= *first {
            return Ok(());
        }

        self.merge(files, token).await
    }

    /// Merges the chain into one new layer in `files`, named with `token`.
    ///
    /// # Errors
    /// - The layers can't be read, or the merged one can't be written.
    #[instrument(skip_all)]
    async fn merge(&mut self, files: &MemoryFiles, token: i64) -> Result<()> {
        let name = MemoryFiles::layer(token, files.next_number().await?);
        let layers: Vec<PathBuf> = self.layers.iter().map(|layer| files.file(layer)).collect();
        let merged = files.file(&name);
        self.blocking(move |_, hashes| merge_layers(&layers, &merged, hashes))
            .await?;
        self.layers = vec![name];

        Ok(())
    }

    /// Runs `work` on the RAM's file and page hashes on a blocking thread.
    async fn blocking<T: Send + 'static>(
        &mut self,
        work: impl FnOnce(&File, &mut [u64]) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let file = self.file.try_clone()?;
        let mut hashes = std::mem::take(&mut self.hashes);
        let (hashes, done) = spawn_blocking(move || {
            let done = work(&file, &mut hashes);
            (hashes, done)
        })
        .await
        .expect("work on guest RAM does not panic");
        self.hashes = hashes;

        done
    }
}

/// Consecutive pages of RAM, from page `first` on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Run {
    first: u64,
    pages: u64,
}

impl Run {
    /// Adds this run to the end of `runs`, joining the last one when it directly follows it.
    fn append_to(self, runs: &mut Vec<Run>) {
        match runs.last_mut() {
            Some(last) if last.first + last.pages == self.first => last.pages += self.pages,
            _ => runs.push(self),
        }
    }
}

/// A run of a layer being written, and where its pages are read from: `source` at `offset`.
struct Piece<'a> {
    run: Run,
    source: &'a File,
    offset: u64,
}

/// A page's hash: the first 8 bytes of its BLAKE3 hash.
fn hash(page: &[u8]) -> u64 {
    let digest = blake3::hash(page);
    let (first, _) = digest
        .as_bytes()
        .split_first_chunk()
        .expect("a BLAKE3 hash has 32 bytes");

    u64::from_le_bytes(*first)
}

/// The runs of pages in `ram` whose hashes differ from `hashes`, which it updates to them,
/// hashed on every core.
///
/// # Errors
/// - The RAM can't be read.
fn changed(ram: &File, hashes: &mut [u64]) -> Result<Vec<Run>> {
    let threads = thread::available_parallelism().map_or(1, NonZero::get);
    let share = hashes.len().div_ceil(threads).max(1);

    thread::scope(|scope| {
        let workers: Vec<_> = hashes
            .chunks_mut(share)
            .enumerate()
            .map(|(index, hashes)| {
                scope.spawn(move || changed_from(ram, (index * share) as u64, hashes))
            })
            .collect();
        let mut runs = Vec::new();
        for worker in workers {
            for run in worker.join().expect("hashing RAM does not panic")? {
                run.append_to(&mut runs);
            }
        }

        Ok(runs)
    })
}

/// The runs of pages from page `first` on whose hashes differ from `hashes`, which it updates
/// to them.
fn changed_from(ram: &File, first: u64, hashes: &mut [u64]) -> io::Result<Vec<Run>> {
    let mut buffer = vec![0; (CHUNK_PAGES * PAGE) as usize];
    let mut runs = Vec::new();
    let chunks = (first..).step_by(CHUNK_PAGES as usize);
    for (start, hashes) in chunks.zip(hashes.chunks_mut(CHUNK_PAGES as usize)) {
        let bytes = &mut buffer[..hashes.len() * PAGE as usize];
        ram.read_exact_at(bytes, start * PAGE)?;
        let (pages, _) = bytes.as_chunks::<{ PAGE as usize }>();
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

/// Writes the new layer `path` holding `pieces`, and returns its size in bytes.
///
/// # Errors
/// - A source can't be read, or the layer can't be written.
fn write_layer(path: &Path, pieces: &[Piece]) -> Result<u64> {
    let mut layer = File::create_new(path)?;
    let mut header = Vec::with_capacity(8 + 16 * pieces.len());
    header.extend((pieces.len() as u64).to_le_bytes());
    for piece in pieces {
        header.extend(piece.run.first.to_le_bytes());
        header.extend(piece.run.pages.to_le_bytes());
    }
    layer.write_all(&header)?;

    let mut buffer = vec![0; (CHUNK_PAGES * PAGE) as usize];
    let mut bytes = header.len() as u64;
    for piece in pieces {
        let end = piece.offset + piece.run.pages * PAGE;
        for offset in (piece.offset..end).step_by(buffer.len()) {
            let chunk = &mut buffer[..(end - offset).min(CHUNK_PAGES * PAGE) as usize];
            piece.source.read_exact_at(chunk, offset)?;
            layer.write_all(chunk)?;
            bytes += chunk.len() as u64;
        }
    }

    Ok(bytes)
}

/// Each run in `layer`, with the offset in it of the run's first page.
///
/// # Errors
/// - The layer can't be read.
fn read_runs(layer: &File) -> io::Result<Vec<(Run, u64)>> {
    let word = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().expect("8 bytes"));
    let mut count = [0; 8];
    layer.read_exact_at(&mut count, 0)?;
    let mut header = vec![0; 16 * word(&count) as usize];
    layer.read_exact_at(&mut header, 8)?;

    let mut offset = 8 + header.len() as u64;
    Ok(header
        .as_chunks::<16>()
        .0
        .iter()
        .map(|entry| {
            let run = Run {
                first: word(&entry[..8]),
                pages: word(&entry[8..]),
            };
            let at = offset;
            offset += run.pages * PAGE;
            (run, at)
        })
        .collect())
}

/// Writes `layer`'s pages into `ram`.
///
/// # Errors
/// - The layer can't be read, or the RAM can't be written.
fn apply(ram: &File, layer: &File) -> io::Result<()> {
    let mut buffer = vec![0; (CHUNK_PAGES * PAGE) as usize];
    for (run, at) in read_runs(layer)? {
        let end = run.first + run.pages;
        for start in (run.first..end).step_by(CHUNK_PAGES as usize) {
            let pages = (end - start).min(CHUNK_PAGES);
            let chunk = &mut buffer[..(pages * PAGE) as usize];
            layer.read_exact_at(chunk, at + (start - run.first) * PAGE)?;
            ram.write_all_at(chunk, start * PAGE)?;
        }
    }

    Ok(())
}

/// Writes the new layer `merged` holding what applying `layers` in order to zeroed RAM leaves,
/// taking each page from the last layer that holds it and leaving out the pages that `hashes`,
/// the result's, say are zero.
///
/// # Errors
/// - A layer can't be read, or the merged one can't be written.
fn merge_layers(layers: &[PathBuf], merged: &Path, hashes: &[u64]) -> Result<u64> {
    let layers = layers
        .iter()
        .map(File::open)
        .collect::<io::Result<Vec<_>>>()?;
    let mut newest: Vec<Option<(usize, u64)>> = vec![None; hashes.len()];
    for (number, layer) in layers.iter().enumerate() {
        for (run, at) in read_runs(layer)? {
            for (page, offset) in
                (run.first..run.first + run.pages).zip((at..).step_by(PAGE as usize))
            {
                newest[page as usize] = Some((number, offset));
            }
        }
    }

    let zero = hash(&[0; PAGE as usize]);
    let mut pieces: Vec<Piece> = Vec::new();
    for ((page, source), hash) in (0..).zip(&newest).zip(hashes) {
        let Some((number, offset)) = *source else {
            continue;
        };
        if *hash == zero {
            continue;
        }
        let source = &layers[number];
        match pieces.last_mut() {
            Some(piece)
                if std::ptr::eq(piece.source, source)
                    && piece.run.first + piece.run.pages == page
                    && piece.offset + piece.run.pages * PAGE == offset =>
            {
                piece.run.pages += 1
            }
            _ => pieces.push(Piece {
                run: Run {
                    first: page,
                    pages: 1,
                },
                source,
                offset,
            }),
        }
    }

    write_layer(merged, &pieces)
}
