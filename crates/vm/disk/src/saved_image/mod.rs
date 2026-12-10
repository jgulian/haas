//! An image of the VM, its disk or its RAM, as a save holds it: a chain of
//! layers in the file store, each beside the list of its blocks' hashes. The
//! chain's first layer holds every block of the image that isn't zeros, and
//! each layer after it the blocks that changed since the layer before, which a
//! save finds by comparing each block's hash with the one the chain's hash
//! lists give it. A save holds every layer of its chain, and its hash list,
//! under its own root: the ones before its own are the save before's, put
//! under its root by [`FileStore::copy`], so no save needs another save's
//! files, and a file is never written into once it's put.

#[cfg(test)]
mod tests;

use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::LazyLock;

use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::task::spawn_blocking;

use domain::Fault;
use file_store::FileStore;

/// How many bytes each block of an image is, which is the guest's page size.
const BLOCK_BYTES: usize = 4096;

/// How many blocks a scan reads at once.
const BLOCKS_PER_READ: usize = 256;

/// How many bytes of a layer file are buffered as it's written or read.
const LAYER_BUFFER_BYTES: usize = 1024 * 1024;

/// How many bytes a block's entry in a hash list is: its index, then its hash.
const HASH_ENTRY_BYTES: usize = 8 + size_of::<BlockHash>();

/// A block of zeros, which every block of an image starts as.
static ZEROS: [u8; BLOCK_BYTES] = [0; BLOCK_BYTES];

/// The hash of a block of zeros.
static ZERO_HASH: LazyLock<BlockHash> = LazyLock::new(|| Sha256::digest(ZEROS).into());

/// A block's SHA-256, which stands for what the block holds.
type BlockHash = [u8; 32];

/// Where a save holds an image's chain, which the image's next save builds on.
pub struct SavedImage {
    /// The image's name, which names its layers `<name>.<n>`, and their hash
    /// lists `<name>.<n>.hashes`, under a save's root.
    name: &'static str,
    /// The root of the save whose chain this is.
    root: String,
    /// How many layers the chain has.
    layers: usize,
}

/// What a chain's hash lists say of its image.
struct ChainHashes {
    /// The hash of each block of the image as the chain holds it.
    hashes: Vec<BlockHash>,
    /// How many blocks the layers after the first hold together, which a
    /// restore writes beyond what a full image holds.
    changed_blocks: usize,
}

/// The layer a save adds to an image's chain.
enum Layer {
    /// None, since the image holds what the save before holds.
    Unchanged,
    /// The blocks, by index, that changed since the save before.
    Changes(Vec<u64>),
    /// Every block, by index, that isn't zeros, which starts a new chain.
    Full(Vec<u64>),
}

impl SavedImage {
    /// Saves `image`, named `name`, under `root`: as the next layer of
    /// `previous`'s chain, holding only the blocks whose hashes differ from
    /// what the chain's hash lists give them, or, when there's no `previous`
    /// or the chain's changes would hold more blocks than a full image does,
    /// as a new chain of one full layer. An image that didn't change gets no
    /// layer, only `previous`'s chain under `root`. The layer and its hash
    /// list are written in `directory` first. `image` mustn't change while
    /// it's saved.
    pub async fn save(
        previous: Option<&SavedImage>,
        name: &'static str,
        image: &File,
        root: &str,
        directory: &Path,
        file_store: &impl FileStore,
    ) -> Result<SavedImage, Fault> {
        let previous_hashes = match previous {
            Some(previous) => Some(previous.hashes(directory, file_store).await?),
            None => None,
        };
        let image = image
            .try_clone()
            .expect("An image's file can be duplicated");
        let layer_file = NamedTempFile::new_in(directory)
            .map_err(|_| Fault::Domain("Image: Making a layer's file failed"))?;
        let hash_list_file = NamedTempFile::new_in(directory)
            .map_err(|_| Fault::Domain("Image: Making a hash list's file failed"))?;
        let written_layer = layer_file
            .as_file()
            .try_clone()
            .expect("A layer's file can be duplicated");
        let written_hash_list = hash_list_file
            .as_file()
            .try_clone()
            .expect("A hash list's file can be duplicated");
        let layer = spawn_blocking(move || {
            let hashes = scan(&image)?;
            let layer = Layer::between(previous_hashes.as_ref(), &hashes);
            if let Layer::Changes(blocks) | Layer::Full(blocks) = &layer {
                write_layer(&image, blocks, written_layer)?;
                write_hash_list(&hashes, blocks, written_hash_list)?;
            }

            Ok::<_, io::Error>(layer)
        })
        .await
        .expect("Scanning an image doesn't panic")
        .map_err(|_| Fault::Domain("Image: Writing a layer failed"))?;

        let layers = match layer {
            Layer::Unchanged => {
                let previous = previous.expect("Only an image saved before is unchanged");
                previous.copy_layers(root, file_store).await?;

                return Ok(SavedImage {
                    name,
                    root: root.to_owned(),
                    layers: previous.layers,
                });
            }
            Layer::Changes(_) => {
                let previous = previous.expect("Only an image saved before has changes");
                previous.copy_layers(root, file_store).await?;

                previous.layers + 1
            }
            Layer::Full(_) => 1,
        };
        let layer = layers - 1;
        let written = [
            (layer_key(root, name, layer), layer_file),
            (hash_list_key(root, name, layer), hash_list_file),
        ];
        for (key, file) in written {
            file_store
                .put(&key, file.path())
                .await
                .map_err(|_| Fault::Domain("File store: Putting a save's file failed"))?;
        }

        Ok(SavedImage {
            name,
            root: root.to_owned(),
            layers,
        })
    }

    /// Restores the image named `name` that the save under `root` holds as a
    /// chain of `layers` layers into `image`, which reads as zeros: it writes
    /// each layer's blocks in turn, fetching each into `directory` first. It
    /// returns where the save holds the chain.
    pub async fn restore(
        name: &'static str,
        layers: usize,
        root: &str,
        directory: &Path,
        file_store: &impl FileStore,
        image: &File,
    ) -> Result<SavedImage, Fault> {
        assert!(layers > 0, "A saved image has a layer");
        let path = directory.join(format!("{name}.layer"));
        for layer in 0..layers {
            file_store
                .fetch(&layer_key(root, name, layer), &path)
                .await
                .map_err(|_| Fault::Domain("File store: Fetching a save's file failed"))?;
            let (image, path) = (
                image
                    .try_clone()
                    .expect("An image's file can be duplicated"),
                path.clone(),
            );
            spawn_blocking(move || {
                apply_layer(&path, &image, layer == 0)?;

                fs::remove_file(&path)
            })
            .await
            .expect("Restoring an image doesn't panic")
            .map_err(|_| Fault::Domain("Image: Restoring a layer failed"))?;
        }

        Ok(SavedImage {
            name,
            root: root.to_owned(),
            layers,
        })
    }

    /// How many layers the image's chain has, which its restore takes.
    pub fn layers(&self) -> usize {
        self.layers
    }

    /// What the chain's hash lists say of the image, fetching each into
    /// `directory` in turn.
    async fn hashes(
        &self,
        directory: &Path,
        file_store: &impl FileStore,
    ) -> Result<ChainHashes, Fault> {
        let path = directory.join(format!("{}.hashes", self.name));
        let mut chain = ChainHashes {
            hashes: Vec::new(),
            changed_blocks: 0,
        };
        for layer in 0..self.layers {
            file_store
                .fetch(&hash_list_key(&self.root, self.name, layer), &path)
                .await
                .map_err(|_| Fault::Domain("File store: Fetching a save's file failed"))?;
            let hash_list = tokio::fs::read(&path)
                .await
                .map_err(|_| Fault::Domain("Image: Reading a hash list failed"))?;
            tokio::fs::remove_file(&path)
                .await
                .map_err(|_| Fault::Domain("Image: Removing a hash list failed"))?;
            chain.apply(&hash_list, layer == 0);
        }

        Ok(chain)
    }

    /// Puts each layer of the chain, and its hash list, under `root` too, by
    /// [`FileStore::copy`].
    async fn copy_layers(&self, root: &str, file_store: &impl FileStore) -> Result<(), Fault> {
        for layer in 0..self.layers {
            let copied = [
                (
                    layer_key(&self.root, self.name, layer),
                    layer_key(root, self.name, layer),
                ),
                (
                    hash_list_key(&self.root, self.name, layer),
                    hash_list_key(root, self.name, layer),
                ),
            ];
            for (from, to) in copied {
                file_store
                    .copy(&from, &to)
                    .await
                    .map_err(|_| Fault::Domain("File store: Copying a save's file failed"))?;
            }
        }

        Ok(())
    }
}

impl ChainHashes {
    /// Sets the hash of each block that `hash_list`, as [`write_hash_list`]
    /// writes it, holds. The `first` layer's list sizes the image.
    fn apply(&mut self, hash_list: &[u8], first: bool) {
        let (count, entries) = hash_list.split_at(8);
        let count = u64::from_le_bytes(count.try_into().unwrap()) as usize;
        let (entries, rest) = entries.as_chunks::<HASH_ENTRY_BYTES>();
        assert!(rest.is_empty(), "A hash list holds whole entries");
        if first {
            self.hashes = vec![*ZERO_HASH; count];
        } else {
            self.changed_blocks += entries.len();
        }
        assert_eq!(
            self.hashes.len(),
            count,
            "Each layer of a chain is of the same image"
        );

        for entry in entries {
            let (block, hash) = entry.split_at(8);
            let block = u64::from_le_bytes(block.try_into().unwrap()) as usize;
            self.hashes[block] = hash.try_into().unwrap();
        }
    }
}

impl Layer {
    /// The layer that saves an image whose blocks' hashes are `hashes` after
    /// the chain whose hash lists say `previous`.
    fn between(previous: Option<&ChainHashes>, hashes: &[BlockHash]) -> Layer {
        let full: Vec<u64> = (0..)
            .zip(hashes)
            .filter(|(_, hash)| **hash != *ZERO_HASH)
            .map(|(block, _)| block)
            .collect();
        let Some(previous) = previous else {
            return Layer::Full(full);
        };
        assert_eq!(
            previous.hashes.len(),
            hashes.len(),
            "An image keeps its size"
        );
        let changes: Vec<u64> = (0..)
            .zip(hashes.iter().zip(&previous.hashes))
            .filter(|(_, (now, then))| now != then)
            .map(|(block, _)| block)
            .collect();

        if changes.is_empty() {
            Layer::Unchanged
        } else if previous.changed_blocks + changes.len() > full.len() {
            Layer::Full(full)
        } else {
            Layer::Changes(changes)
        }
    }
}

/// The key of a save's layer `layer` of the image `name`, under the save's
/// `root`.
fn layer_key(root: &str, name: &str, layer: usize) -> String {
    format!("{root}/{name}.{layer}")
}

/// The key of the hash list of a save's layer `layer` of the image `name`,
/// under the save's `root`.
fn hash_list_key(root: &str, name: &str, layer: usize) -> String {
    format!("{}.hashes", layer_key(root, name, layer))
}

/// The hash of each block of `image`. A block in a hole reads as zeros, so it's
/// not read.
fn scan(image: &File) -> io::Result<Vec<BlockHash>> {
    let length = image.metadata()?.len();
    let mut hashes = vec![*ZERO_HASH; length.div_ceil(BLOCK_BYTES as u64) as usize];
    let mut buffer = vec![0; BLOCK_BYTES * BLOCKS_PER_READ];
    // A data range can start in a block the range before ended in.
    let mut unread = 0;
    for range in super::data_ranges(image)? {
        let end = range.end.div_ceil(BLOCK_BYTES as u64);
        let mut block = unread.max(range.start / BLOCK_BYTES as u64);
        while block < end {
            let count = (end - block).min(BLOCKS_PER_READ as u64);
            let read = read_blocks(image, length, block, count as usize, &mut buffer)?;
            for (contents, hash) in read.chunks(BLOCK_BYTES).zip(&mut hashes[block as usize..]) {
                *hash = block_hash(contents);
            }
            block += count;
        }
        unread = end;
    }

    Ok(hashes)
}

/// Writes a layer of `blocks` of `image` to the empty file `layer`: the image's
/// length, then each block's index and contents, in order.
fn write_layer(image: &File, blocks: &[u64], layer: File) -> io::Result<()> {
    let length = image.metadata()?.len();
    let mut layer = BufWriter::with_capacity(LAYER_BUFFER_BYTES, layer);
    layer.write_all(&length.to_le_bytes())?;
    let mut buffer = vec![0; BLOCK_BYTES];
    for &block in blocks {
        let contents = read_blocks(image, length, block, 1, &mut buffer)?;
        layer.write_all(&block.to_le_bytes())?;
        layer.write_all(contents)?;
    }

    layer.into_inner().map_err(io::IntoInnerError::into_error)?;

    Ok(())
}

/// Writes the hash list of a layer of `blocks` of an image whose blocks'
/// hashes are `hashes` to the empty file `hash_list`: how many blocks the image
/// has, then each block's index and hash, in order.
fn write_hash_list(hashes: &[BlockHash], blocks: &[u64], hash_list: File) -> io::Result<()> {
    let mut hash_list = BufWriter::with_capacity(LAYER_BUFFER_BYTES, hash_list);
    hash_list.write_all(&(hashes.len() as u64).to_le_bytes())?;
    for &block in blocks {
        hash_list.write_all(&block.to_le_bytes())?;
        hash_list.write_all(&hashes[block as usize])?;
    }

    hash_list
        .into_inner()
        .map_err(io::IntoInnerError::into_error)?;

    Ok(())
}

/// Writes each block of the layer at `path` into `image`. The `first` layer of
/// a chain sizes `image`.
fn apply_layer(path: &Path, image: &File, first: bool) -> io::Result<()> {
    let mut layer = BufReader::with_capacity(LAYER_BUFFER_BYTES, File::open(path)?);
    let mut word = [0; 8];
    layer.read_exact(&mut word)?;
    let length = u64::from_le_bytes(word);
    if first {
        image.set_len(length)?;
    }
    assert_eq!(
        image.metadata()?.len(),
        length,
        "Each layer of a chain is of the same image"
    );

    let mut contents = vec![0; BLOCK_BYTES];
    while !layer.fill_buf()?.is_empty() {
        layer.read_exact(&mut word)?;
        layer.read_exact(&mut contents)?;
        let block = u64::from_le_bytes(word);
        let start = block * BLOCK_BYTES as u64;
        let written = (length - start).min(BLOCK_BYTES as u64) as usize;
        image.write_all_at(&contents[..written], start)?;
    }

    Ok(())
}

/// Reads `count` blocks of `image`, whose length is `length`, from `first` on
/// into `buffer`, with what's past the image's end as zeros.
fn read_blocks<'a>(
    image: &File,
    length: u64,
    first: u64,
    count: usize,
    buffer: &'a mut [u8],
) -> io::Result<&'a [u8]> {
    let start = first * BLOCK_BYTES as u64;
    let blocks = &mut buffer[..count * BLOCK_BYTES];
    let readable = (length - start).min(blocks.len() as u64) as usize;
    image.read_exact_at(&mut blocks[..readable], start)?;
    blocks[readable..].fill(0);

    Ok(blocks)
}

/// The hash of the block `contents`.
fn block_hash(contents: &[u8]) -> BlockHash {
    if contents == ZEROS {
        return *ZERO_HASH;
    }

    Sha256::digest(contents).into()
}
