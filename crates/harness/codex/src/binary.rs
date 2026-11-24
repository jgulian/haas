use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use sha2::{Digest, Sha256};

use domain::{DomainDrive, DriveError};

const RELEASE: &str = "rust-v0.166.0";
const TARGET: &str = "x86_64-unknown-linux-musl";

/// Downloads the pinned Codex `name` release binary (caching it under
/// `target/tmp/codex`), verifies its `sha256`, and installs it at
/// `/usr/local/bin/{name}` on `drive`.
pub(crate) fn install(
    name: &str,
    sha256: &str,
    drive: &mut dyn DomainDrive,
) -> Result<(), DriveError> {
    let binary = cached_binary(name, sha256);
    let path = Path::new("/usr/local/bin").join(name);
    drive.write(&path, &binary)?;

    drive.set_mode(&path, 0o755)
}

fn cache_directory() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../target/tmp/codex")
}

fn cached_binary(name: &str, sha256: &str) -> Vec<u8> {
    let directory = cache_directory();
    let cached = directory.join(format!("{name}-{RELEASE}-{sha256}"));
    if let Ok(bytes) = fs::read(&cached)
        && format!("{:x}", Sha256::digest(&bytes)) == sha256
    {
        return bytes;
    }

    let archive = format!(
        "https://github.com/openai/codex/releases/download/{RELEASE}/{name}-{TARGET}.tar.gz"
    );
    let download = Command::new("sh")
        .args([
            "-c",
            r#"curl -sSfL "$0" | tar -xzOf - "$1""#,
            &archive,
            &format!("{name}-{TARGET}"),
        ])
        .output()
        .expect("sh starts");
    assert!(
        download.status.success(),
        "{archive} downloads: {}",
        String::from_utf8_lossy(&download.stderr)
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(&download.stdout)),
        sha256,
        "{archive} holds the {name} we pinned"
    );

    fs::create_dir_all(&directory).expect("Creating the codex binary cache directory succeeds");
    let part = directory.join(format!(
        "{name}-{RELEASE}-{sha256}.part.{}.{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    fs::write(&part, &download.stdout).expect("Writing the downloaded codex binary succeeds");
    let _ = fs::rename(&part, &cached);
    let _ = fs::remove_file(&part);

    download.stdout
}
