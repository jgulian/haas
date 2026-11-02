//! What tests share: scratch directories in the worktree's `target/tmp` instead of `/tmp`, the
//! reference Alpine image `images/alpine/build.sh` builds, and workspace archives.

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use tempfile::TempDir;

const ROOT: &str = env!("CARGO_MANIFEST_DIR");

/// Sends the host's first message back. It then stays connected, since the host drops a message
/// whose sender closes before the host takes it.
pub(crate) const ECHO: &str = r#"from channel import Channel

channel = Channel.connect("echo")
channel.send({"echo": channel.receive()})
channel.receive()
"#;

/// A directory in `target/tmp`, removed when dropped.
pub(crate) fn scratch() -> TempDir {
    let tmp = Path::new(ROOT).join("target/tmp");
    fs::create_dir_all(&tmp).unwrap();

    tempfile::tempdir_in(tmp).unwrap()
}

/// The reference Alpine image's directory, `target/images/alpine`, built the first time a test
/// asks.
pub(crate) fn alpine() -> PathBuf {
    image("alpine")
}

pub(crate) fn alpine_firecracker() -> PathBuf {
    image("alpine-firecracker")
}

fn image(name: &str) -> PathBuf {
    let image = Path::new(ROOT).join("target/images").join(name);
    let built = Command::new(Path::new(ROOT).join("images").join(name).join("build.sh"))
        .arg(&image)
        .status();
    assert!(built.unwrap().success(), "The {name} image builds");

    image
}

/// A tar.gz in `root` holding `files`, by name and contents.
pub(crate) fn archive(root: &Path, files: &[(&str, &str)]) -> PathBuf {
    let source = root.join("source");
    fs::create_dir(&source).unwrap();
    for (name, contents) in files {
        fs::write(source.join(name), contents).unwrap();
    }
    let archive = root.join("source.tar.gz");
    let archived = Command::new("tar")
        .arg("-czf")
        .arg(&archive)
        .arg("-C")
        .arg(&source)
        .arg(".")
        .status();
    assert!(archived.unwrap().success());

    archive
}
