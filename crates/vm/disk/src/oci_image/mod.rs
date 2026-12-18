//! A root disk made from an OCI image, without anything of the image becoming
//! a file on the host: its layers are copied into one tar, which `mke2fs`
//! fills the disk from.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Take};
use std::ops::Bound;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use flate2::bufread::MultiGzDecoder;
use serde::Deserialize;
use serde::de::{DeserializeOwned, IgnoredAny};
use sha2::{Digest, Sha256};
use tar::{Archive, Builder, EntryType, Header};
use tempfile::TempPath;

use super::{inside_root, room, unpacked_with};
use domain::Fault;

/// The media types of an index, whose manifests are looked through for the
/// image's.
const INDEX_TYPES: [&str; 2] = [
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
];

/// The start of a whiteout's name, which hides what lower layers put at the
/// rest of the name.
const WHITEOUT: &[u8] = b".wh.";

/// The name of an opaque whiteout, which hides what lower layers put in its
/// directory.
const OPAQUE: &[u8] = b".wh..wh..opq";

/// The free space a root starts with, for the workspace and whatever the guest
/// installs.
const HEADROOM: u64 = 512 * 1024 * 1024;

/// The inodes a root starts with beyond its entries', as many as
/// [`HEADROOM`] gets by default.
const HEADROOM_INODES: u64 = 512 * 64;

const NOT_A_LAYOUT: Fault = Fault::Guest("OCI image: It isn't an OCI layout tar");

const NOT_JSON: Fault = Fault::Guest("OCI image: Its index, a manifest or its config is malformed");

const NOT_A_LAYER: Fault = Fault::Guest("OCI image: A layer isn't a tar or a gzipped tar");

const LEAVES_ROOT: Fault = Fault::Guest("OCI image: An entry's name leaves the root");

const UNWRITABLE: Fault = Fault::Guest("OCI image: An entry can't be written to the root's tar");

/// Makes the new ext4 disk `rootfs` of the root of the one linux/amd64 image in
/// the OCI layout tar `layout`, its layers applied in order with whiteouts
/// honored and the tar `guest_files` applied on top. The disk is sized for the
/// root with [`HEADROOM`] to spare.
///
/// The layout is untrusted, so what's wrong with it is the guest's fault: a
/// blob that isn't what its digest says, a layer that isn't a plain or
/// gzipped tar, an entry that leaves the root, layers unpacking past
/// [`super::UNPACKED_LIMIT`], or an image that isn't Alpine with its Python
/// at `/usr/bin/python3` and msgpack for it, or that sets an entrypoint or
/// exposes ports, which haas doesn't run or open.
pub fn build_oci_root(layout: &Path, guest_files: &Path, rootfs: &Path) -> Result<(), Fault> {
    let layout = Layout::read(layout)?;
    let manifest = layout.manifest()?;
    let config: ImageConfig = layout.blob(&manifest.config.digest)?.json()?;
    config.check()?;
    let mut layers = manifest
        .layers
        .iter()
        .map(|layer| layout.blob(&layer.digest))
        .collect::<Result<Vec<_>, _>>()?;
    layers.push(Part::whole(guest_files));

    let winners = choose(&layers)?;
    check_root(&winners)?;
    let tar = TempPath::try_from_path(rootfs.with_extension("tar"))
        .expect("The root's tar is beside the disk");
    let (bytes, entries) = write_root(&layers, &winners, &tar)?;
    let made = Command::new("mke2fs")
        .args(["-q", "-t", "ext4", "-E", "root_owner=0:0", "-N"])
        .arg((entries + HEADROOM_INODES).to_string())
        .arg("-d")
        .arg(&tar)
        .arg(rootfs)
        .arg(format!(
            "{}k",
            (room(bytes, entries) + HEADROOM).div_ceil(1024)
        ))
        .output()
        .expect("mke2fs starts");
    if !made.status.success() {
        return Err(Fault::Guest(
            "OCI image: mke2fs can't make a disk of its root",
        ));
    }

    Ok(())
}

#[derive(Deserialize)]
struct Index {
    manifests: Vec<Descriptor>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Descriptor {
    media_type: Option<String>,
    digest: String,
    platform: Option<Platform>,
}

#[derive(Deserialize)]
struct Platform {
    os: String,
    architecture: String,
}

#[derive(Deserialize)]
struct Manifest {
    config: Descriptor,
    layers: Vec<Descriptor>,
}

/// An image's config: its platform, and what a container of it would run.
#[derive(Deserialize)]
struct ImageConfig {
    #[serde(flatten)]
    platform: Platform,
    config: Option<RunConfig>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RunConfig {
    entrypoint: Option<Vec<String>>,
    exposed_ports: Option<HashMap<String, IgnoredAny>>,
}

/// A part of a file: a blob of a layout tar, or a whole tar.
struct Part<'a> {
    file: &'a Path,
    offset: u64,
    length: u64,
}

/// An OCI layout tar's files, by name.
struct Layout<'a> {
    file: &'a Path,
    files: HashMap<PathBuf, (u64, u64)>,
}

/// The entry a path of the root comes from last.
struct Winner {
    layer: usize,
    entry: usize,
    kind: Kind,
}

enum Kind {
    /// A directory, written before anything else, with what it keeps.
    Directory(Metadata),
    File,
    /// A hard link to the path of a file in its own layer.
    HardLink(PathBuf),
    /// A symlink, a device or a FIFO.
    Other,
}

/// What the root keeps of an entry besides its name, contents and link.
struct Metadata {
    mode: u32,
    uid: u64,
    gid: u64,
    mtime: u64,
    /// The major and minor numbers of a device.
    device: Option<(u32, u32)>,
}

impl Platform {
    fn is_linux_amd64(&self) -> bool {
        self.os == "linux" && self.architecture == "amd64"
    }
}

impl ImageConfig {
    /// Whether the image is linux/amd64 and sets no entrypoint or exposed
    /// ports. The rest of what a container would run with is ignored.
    fn check(&self) -> Result<(), Fault> {
        if !self.platform.is_linux_amd64() {
            return Err(Fault::Guest("OCI image: It isn't linux/amd64"));
        }
        let run = self.config.as_ref();
        if run
            .and_then(|run| run.entrypoint.as_ref())
            .is_some_and(|entrypoint| !entrypoint.is_empty())
        {
            return Err(Fault::Guest(
                "OCI image: It sets an entrypoint, which haas doesn't run",
            ));
        }
        if run
            .and_then(|run| run.exposed_ports.as_ref())
            .is_some_and(|ports| !ports.is_empty())
        {
            return Err(Fault::Guest(
                "OCI image: It exposes ports, which haas doesn't open",
            ));
        }

        Ok(())
    }
}

impl Part<'_> {
    fn whole(file: &Path) -> Part<'_> {
        let length = fs::metadata(file)
            .expect("A whole tar's length can be read")
            .len();

        Part {
            file,
            offset: 0,
            length,
        }
    }

    fn read(&self) -> Take<File> {
        let mut file = File::open(self.file).expect("A part's file can be opened");
        file.seek(SeekFrom::Start(self.offset))
            .expect("A part's file can be read");

        file.take(self.length)
    }

    fn json<T: DeserializeOwned>(&self) -> Result<T, Fault> {
        serde_json::from_reader(BufReader::new(self.read())).map_err(|_| NOT_JSON)
    }

    /// The part as a tar, gunzipped when it's gzipped.
    fn tar(&self) -> Archive<Box<dyn Read + '_>> {
        let mut reader = BufReader::new(self.read());
        let gzipped = reader
            .fill_buf()
            .expect("A part's file can be read")
            .starts_with(&[0x1f, 0x8b]);
        let reader: Box<dyn Read> = if gzipped {
            Box::new(MultiGzDecoder::new(reader))
        } else {
            Box::new(reader)
        };

        Archive::new(reader)
    }
}

impl Layout<'_> {
    fn read(file: &Path) -> Result<Layout<'_>, Fault> {
        let mut archive = Archive::new(File::open(file).expect("A layout can be opened"));
        let mut files = HashMap::new();
        for entry in archive.entries_with_seek().map_err(|_| NOT_A_LAYOUT)? {
            let entry = entry.map_err(|_| NOT_A_LAYOUT)?;
            if entry.header().entry_type().is_file() {
                let name = inside_root(&entry.path_bytes()).ok_or(LEAVES_ROOT)?;
                files.insert(name, (entry.raw_file_position(), entry.size()));
            }
        }

        Ok(Layout { file, files })
    }

    fn part(&self, name: &Path) -> Option<Part<'_>> {
        let &(offset, length) = self.files.get(name)?;

        Some(Part {
            file: self.file,
            offset,
            length,
        })
    }

    /// The blob `digest` names, checked against it.
    fn blob(&self, digest: &str) -> Result<Part<'_>, Fault> {
        let hex = digest
            .strip_prefix("sha256:")
            .filter(|hex| {
                hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
            .ok_or(Fault::Guest("OCI image: A digest isn't a sha256 digest"))?;
        let blob = self
            .part(&Path::new("blobs/sha256").join(hex))
            .ok_or(Fault::Guest("OCI image: A blob is missing"))?;
        let mut sha256 = Sha256::new();
        io::copy(&mut blob.read(), &mut sha256).expect("A blob can be read");
        if format!("{:x}", sha256.finalize()) != hex {
            return Err(Fault::Guest("OCI image: A blob isn't what its digest says"));
        }

        Ok(blob)
    }

    /// The manifest of the layout's one linux/amd64 image, looked for through
    /// nested indexes. Manifests that name no platform, like attestations,
    /// only count where none names one.
    fn manifest(&self) -> Result<Manifest, Fault> {
        let index = self.part(Path::new("index.json")).ok_or(NOT_A_LAYOUT)?;
        let mut index: Index = index.json()?;
        loop {
            let platformed = index
                .manifests
                .iter()
                .any(|manifest| manifest.platform.is_some());
            let mut images = index.manifests.into_iter().filter(|manifest| {
                !platformed
                    || manifest
                        .platform
                        .as_ref()
                        .is_some_and(Platform::is_linux_amd64)
            });
            let (Some(image), None) = (images.next(), images.next()) else {
                return Err(Fault::Guest(
                    "OCI image: The layout doesn't have one linux/amd64 image",
                ));
            };
            let blob = self.blob(&image.digest)?;
            if !image
                .media_type
                .is_some_and(|media_type| INDEX_TYPES.contains(&media_type.as_str()))
            {
                return blob.json();
            }
            index = blob.json()?;
        }
    }
}

impl Metadata {
    /// The metadata of a directory no layer names, which is root's.
    const DIRECTORY: Metadata = Metadata {
        mode: 0o755,
        uid: 0,
        gid: 0,
        mtime: 0,
        device: None,
    };

    fn of(header: &Header) -> io::Result<Metadata> {
        let entry_type = header.entry_type();
        let device = if entry_type.is_character_special() || entry_type.is_block_special() {
            header.device_major()?.zip(header.device_minor()?)
        } else {
            None
        };

        Ok(Metadata {
            mode: header.mode()?,
            uid: header.uid()?,
            gid: header.gid()?,
            mtime: header.mtime()?,
            device,
        })
    }

    fn header(&self, entry_type: EntryType, size: u64) -> Header {
        let mut header = Header::new_gnu();
        header.set_entry_type(entry_type);
        header.set_mode(self.mode);
        header.set_uid(self.uid);
        header.set_gid(self.gid);
        header.set_mtime(self.mtime);
        header.set_size(size);
        if let Some((major, minor)) = self.device {
            header
                .set_device_major(major)
                .expect("A GNU header has a device's numbers");
            header
                .set_device_minor(minor)
                .expect("A GNU header has a device's numbers");
        }

        header
    }
}

/// The paths at and under `path` that a layer below `layer` put there.
fn lower(winners: &BTreeMap<PathBuf, Winner>, path: &Path, layer: usize) -> Vec<PathBuf> {
    winners
        .range::<Path, _>((Bound::Included(path), Bound::Unbounded))
        .take_while(|(name, _)| name.starts_with(path))
        .filter(|(_, winner)| winner.layer < layer)
        .map(|(name, _)| name.clone())
        .collect()
}

/// Which entry of which layer each path of the root comes from. Paths sort
/// by component, so everything under a path follows it.
fn choose(layers: &[Part<'_>]) -> Result<BTreeMap<PathBuf, Winner>, Fault> {
    let mut winners = BTreeMap::new();
    let mut unpacked = 0;
    for (layer, part) in layers.iter().enumerate() {
        let mut archive = part.tar();
        for (entry, read) in archive.entries().map_err(|_| NOT_A_LAYER)?.enumerate() {
            let read = read.map_err(|_| NOT_A_LAYER)?;
            if read.header().entry_type().is_pax_global_extensions() {
                continue;
            }
            unpacked = unpacked_with(unpacked, read.size()).ok_or(Fault::Guest(
                "OCI image: Its layers unpack to more than 8 GiB",
            ))?;
            let path = inside_root(&read.path_bytes()).ok_or(LEAVES_ROOT)?;
            let parent = path.parent().unwrap_or(Path::new(""));
            let name = path.file_name().unwrap_or_default().as_bytes();
            let header = read.header();
            let entry_type = header.entry_type();
            if name == OPAQUE {
                for hidden in lower(&winners, parent, layer) {
                    if hidden != parent {
                        winners.remove(&hidden);
                    }
                }
            } else if let Some(hidden) = name.strip_prefix(WHITEOUT) {
                for hidden in lower(&winners, &parent.join(OsStr::from_bytes(hidden)), layer) {
                    winners.remove(&hidden);
                }
            } else if !path.as_os_str().is_empty() {
                let kind = if entry_type.is_dir() {
                    Kind::Directory(Metadata::of(header).map_err(|_| NOT_A_LAYER)?)
                } else if entry_type.is_file() {
                    Kind::File
                } else if entry_type.is_hard_link() {
                    let target = read.link_name_bytes().unwrap_or_default();
                    Kind::HardLink(inside_root(&target).ok_or(LEAVES_ROOT)?)
                } else if entry_type.is_symlink()
                    || entry_type.is_character_special()
                    || entry_type.is_block_special()
                    || entry_type.is_fifo()
                {
                    Kind::Other
                } else {
                    return Err(Fault::Guest(
                        "OCI image: A layer has an entry that isn't a file, directory, link, \
                         device or FIFO",
                    ));
                };
                if !matches!(kind, Kind::Directory(_)) {
                    for hidden in lower(&winners, &path, layer) {
                        winners.remove(&hidden);
                    }
                }
                winners.insert(path, Winner { layer, entry, kind });
            }
        }
    }

    Ok(winners)
}

/// Whether the root is Alpine, which haas's inittab is for, with Alpine's
/// Python at `/usr/bin/python3` and msgpack for it, which haas's guest side
/// runs on.
fn check_root(winners: &BTreeMap<PathBuf, Winner>) -> Result<(), Fault> {
    if !winners.contains_key(Path::new("etc/alpine-release")) {
        return Err(Fault::Guest("OCI image: It isn't Alpine"));
    }
    if !winners.contains_key(Path::new("usr/bin/python3")) {
        return Err(Fault::Guest("OCI image: It has no /usr/bin/python3"));
    }
    let libraries = Path::new("usr/lib");
    let msgpack = winners
        .range::<Path, _>((Bound::Included(libraries), Bound::Unbounded))
        .take_while(|(path, _)| path.starts_with(libraries))
        .any(|(path, _)| {
            path.components().count() == 6 && path.ends_with("site-packages/msgpack/__init__.py")
        });
    if !msgpack {
        return Err(Fault::Guest(
            "OCI image: Its Python has no msgpack in /usr/lib/python3.*/site-packages",
        ));
    }

    Ok(())
}

/// Writes the root `winners` describes to the new tar `tar`: every directory
/// first, parents before children, so an entry's directory is there whichever
/// layer it comes from, then the rest in the layers' order. Gives the bytes of
/// its files and how many entries it has, to size a disk by.
///
/// A hard link stays one when its target is still its layer's file. Otherwise
/// its target is another layer's by now, so it's a copy of the file its own
/// layer linked it to, written where that file is in the layer.
fn write_root(
    layers: &[Part<'_>],
    winners: &BTreeMap<PathBuf, Winner>,
    tar: &Path,
) -> Result<(u64, u64), Fault> {
    let mut root = Builder::new(BufWriter::new(
        File::create_new(tar).expect("The root's tar can be made"),
    ));
    let mut directories = BTreeMap::new();
    let mut copies: HashMap<(usize, &Path), Vec<&Path>> = HashMap::new();
    for (path, winner) in winners {
        match &winner.kind {
            Kind::Directory(metadata) => {
                directories.insert(path.as_path(), metadata);
            }
            Kind::HardLink(target) => {
                let linked = winners.get(target).is_some_and(|linked| {
                    linked.layer == winner.layer && matches!(linked.kind, Kind::File)
                });
                if !linked {
                    copies
                        .entry((winner.layer, target.as_path()))
                        .or_default()
                        .push(path);
                }
            }
            Kind::File | Kind::Other => {}
        }
    }
    for path in winners.keys() {
        for parent in path.ancestors().skip(1) {
            if !parent.as_os_str().is_empty() {
                directories.entry(parent).or_insert(&Metadata::DIRECTORY);
            }
        }
    }
    for (path, metadata) in &directories {
        let mut header = metadata.header(EntryType::Directory, 0);
        root.append_data(&mut header, path, io::empty())
            .map_err(|_| UNWRITABLE)?;
    }

    let mut bytes = 0;
    let mut copied = HashSet::new();
    for (layer, part) in layers.iter().enumerate() {
        let mut archive = part.tar();
        for (entry, read) in archive.entries().map_err(|_| NOT_A_LAYER)?.enumerate() {
            let mut read = read.map_err(|_| NOT_A_LAYER)?;
            let path = inside_root(&read.path_bytes()).ok_or(LEAVES_ROOT)?;
            let metadata = Metadata::of(read.header()).map_err(|_| NOT_A_LAYER)?;
            let size = read.size();
            if let Some(links) = copies.get(&(layer, path.as_path()))
                && read.header().entry_type().is_file()
            {
                let (first, rest) = links.split_first().expect("A copy is of some link");
                let mut header = metadata.header(EntryType::Regular, size);
                root.append_data(&mut header, first, &mut read)
                    .map_err(|_| UNWRITABLE)?;
                for link in rest {
                    let mut header = metadata.header(EntryType::Link, 0);
                    root.append_link(&mut header, link, first)
                        .map_err(|_| UNWRITABLE)?;
                }
                bytes += size;
                copied.extend(links.iter().copied());
                continue;
            }
            let Some(winner) = winners
                .get(&path)
                .filter(|winner| (winner.layer, winner.entry) == (layer, entry))
            else {
                continue;
            };

            let entry_type = read.header().entry_type();
            match &winner.kind {
                Kind::Directory(_) => {}
                Kind::HardLink(target) if copies.contains_key(&(layer, target.as_path())) => {
                    if !copied.contains(path.as_path()) {
                        return Err(Fault::Guest(
                            "OCI image: A hard link's target isn't a file before it in its layer",
                        ));
                    }
                }
                Kind::HardLink(target) => {
                    let mut header = metadata.header(EntryType::Link, 0);
                    root.append_link(&mut header, &path, target)
                        .map_err(|_| UNWRITABLE)?;
                }
                Kind::File => {
                    let mut header = metadata.header(EntryType::Regular, size);
                    root.append_data(&mut header, &path, &mut read)
                        .map_err(|_| UNWRITABLE)?;
                    bytes += size;
                }
                Kind::Other if entry_type.is_symlink() => {
                    let target = read
                        .link_name()
                        .map_err(|_| UNWRITABLE)?
                        .unwrap_or_default();
                    let mut header = metadata.header(EntryType::Symlink, 0);
                    root.append_link(&mut header, &path, target)
                        .map_err(|_| UNWRITABLE)?;
                }
                Kind::Other => {
                    let mut header = metadata.header(entry_type, 0);
                    root.append_data(&mut header, &path, io::empty())
                        .map_err(|_| UNWRITABLE)?;
                }
            }
        }
    }
    root.into_inner()
        .and_then(|tar| tar.into_inner().map_err(io::IntoInnerError::into_error))
        .map_err(|_| UNWRITABLE)?;

    Ok((bytes, (winners.len() + directories.len()) as u64))
}
