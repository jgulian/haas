//! On a disposable, networkless worker, run the compiled sandbox test binary
//! with `--ignored --test-threads=1` under a ten-second runtime limit.
//! The trusted worker needs root for CRIU 4.2 (including UTS restore), cgroup
//! v2, bubblewrap, setpriv and static /bin/busybox. The guest gets only UID
//! and GID 1000. Other groups cannot be restored in its single-ID mapping.
//! Provide writable `target/sandbox-tmp` with traversable parents and a working
//! CRIU kernel (including socket diagnostics and conntrack netlink). Include
//! iproute2 and iptables for the private network namespace, `/dev/net/tun`,
//! and the Alpine image and debugfs for its Python. AppArmor must be as
//! [`crate::SandboxVm`] requires.

use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::{PermissionsExt, chown};
use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

use super::Sandbox;
use crate::console::Console;
use domain::IMAGE_ROOTFS;

impl Console {
    /// Sends a suffix and waits until the guest has recorded the result.
    fn append(&mut self, suffix: &str) {
        writeln!(self.input, "{suffix}").unwrap();
        let mut done = [0; 5];
        self.output.read_exact(&mut done).unwrap();
        assert_eq!(&done, b"done\n");
    }
}

/// Copies a filesystem with its ownership, permissions and FIFOs intact.
fn copy_tree(source: &Path, destination: &Path) {
    let mut copy = Command::new("cp");
    copy.arg("-a").arg(source).arg(destination);
    assert!(copy.status().unwrap().success());
}

/// Prepares the private guest root under the test's checkpoint directory.
fn fixture(base: Option<&Path>) -> TempDir {
    let scratch = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o711))
        .tempdir_in(fs::canonicalize("target/sandbox-tmp").unwrap())
        .unwrap();
    let root = scratch.path().join("original");
    if let Some(base) = base {
        copy_tree(base, &root);
    }
    fs::create_dir_all(root.join("proc")).unwrap();
    fs::create_dir_all(root.join("dev")).unwrap();
    fs::write(root.join("dev/null"), []).unwrap();
    if base.is_none() {
        fs::create_dir(root.join("bin")).unwrap();
        fs::copy("/bin/busybox", root.join("bin/sh")).unwrap();
    }
    chown(&root, Some(1000), Some(1000)).unwrap();
    scratch
}

fn launch(root: &Path, script: &str) -> (Sandbox, Console) {
    let (sandbox, mut console) = Sandbox::boot(root, script).unwrap();
    let mut ready = [0; 6];
    console.output.read_exact(&mut ready).unwrap();
    assert_eq!(&ready, b"ready\n");
    (sandbox, console)
}

/// Completes the original before restoring the copy. Rebinds only the
/// console pipes so each guest receives a separate suffix.
fn fork(images: &Path, mut original: Sandbox, mut console: Console, [first, second]: [&str; 2]) {
    let root = images.join("original");
    let copy = images.join("copy");
    original.dump_and_freeze(images).unwrap();
    copy_tree(&root, &copy);

    original.thaw().unwrap();
    console.append(first);

    let (mut restored, mut other) =
        Sandbox::restore(&copy, images, &console.pipes().unwrap()).unwrap();
    restored.thaw().unwrap();
    other.append(second);
}

#[test]
#[ignore = "requires a dedicated CRIU worker with no external network"]
fn a_restored_writer_continues_in_its_own_copy_of_the_open_file() {
    let scratch = fixture(None);
    let images = scratch.path();
    let (original, console) = launch(
        &images.join("original"),
        r#"exec 3>/data
            printf A >&3
            echo ready
            read suffix
            printf %s "$suffix" >&3
            echo done
            read line"#,
    );
    fork(images, original, console, ["B", "C"]);
    assert_eq!(fs::read(images.join("original/data")).unwrap(), b"AB");
    assert_eq!(fs::read(images.join("copy/data")).unwrap(), b"AC");
}

/// The guest runs both TCP endpoints on loopback, with the image's Python.
#[test]
#[ignore = "requires a dedicated CRIU worker with no external network"]
fn a_checkpointed_loopback_stream_finishes_independently_in_each_copy() {
    let image = testing::alpine().join(IMAGE_ROOTFS);
    let base = testing::scratch();
    let extract = Command::new("debugfs")
        .arg("-R")
        .arg(format!("rdump /bin /lib /usr {}", base.path().display()))
        .arg(image)
        .status();
    assert!(extract.unwrap().success());
    let scratch = fixture(Some(base.path()));
    let images = scratch.path();
    let root = images.join("original");
    fs::write(root.join("loopback.py"), include_bytes!("loopback.py")).unwrap();

    let (original, console) = launch(&root, "exec /usr/bin/python3 -B /loopback.py");
    fork(images, original, console, ["A", "B"]);
    assert_eq!(fs::read(images.join("original/data")).unwrap(), b"A");
    assert_eq!(fs::read(images.join("copy/data")).unwrap(), b"B");
}
