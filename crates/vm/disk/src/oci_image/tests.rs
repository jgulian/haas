use std::fs;
use std::path::Path;

use sha2::{Digest, Sha256};
use tar::{Builder, Header};

use super::build_oci_root;
use crate::Drive;
use domain::{DomainDrive, DriveError};

#[test]
fn a_root_made_from_an_oci_image_has_its_layers_files_with_whiteouts_applied_and_haas_s_on_top() {
    // Setup
    let scratch = testing::scratch();
    let lower = tar(&[
        ("etc/alpine-release", b"3.25.0\n"),
        ("usr/bin/python3", b""),
        ("usr/lib/python3.14/site-packages/msgpack/__init__.py", b""),
        ("etc/inittab", b"Alpine's\n"),
        ("etc/motd", b"Welcome\n"),
    ]);
    let upper = tar(&[("etc/.wh.motd", b""), ("etc/hostname", b"image\n")]);
    let config = br#"{"os":"linux","architecture":"amd64","config":{"Cmd":["/bin/sh"]}}"#;
    let manifest = format!(
        r#"{{"config":{{"digest":"{}"}},"layers":[{{"digest":"{}"}},{{"digest":"{}"}}]}}"#,
        digest(config),
        digest(&lower),
        digest(&upper),
    );
    let index = format!(
        r#"{{"manifests":[{{"digest":"{}"}}]}}"#,
        digest(manifest.as_bytes())
    );
    let blobs = [config.to_vec(), lower, upper, manifest.into_bytes()]
        .map(|blob| (format!("blobs/sha256/{}", &digest(&blob)[7..]), blob));
    let mut layout: Vec<(&str, &[u8])> = vec![("index.json", index.as_bytes())];
    layout.extend(
        blobs
            .iter()
            .map(|(name, blob)| (name.as_str(), blob.as_slice())),
    );
    fs::write(scratch.path().join("layout.tar"), tar(&layout)).unwrap();
    fs::write(
        scratch.path().join("guest-files.tar"),
        tar(&[("etc/inittab", b"haas's\n")]),
    )
    .unwrap();
    let rootfs = scratch.path().join("rootfs.ext4");

    // Execution
    build_oci_root(
        &scratch.path().join("layout.tar"),
        &scratch.path().join("guest-files.tar"),
        &rootfs,
    )
    .unwrap();

    // Checks
    let drive = Drive::new(rootfs);
    assert_eq!(drive.read(Path::new("/etc/inittab")).unwrap(), b"haas's\n");
    assert_eq!(drive.read(Path::new("/etc/hostname")).unwrap(), b"image\n");
    assert!(matches!(
        drive.read(Path::new("/etc/motd")),
        Err(DriveError::NotFound)
    ));
}

/// A tar of the files given, by name.
fn tar(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = Builder::new(Vec::new());
    for (name, contents) in files {
        let mut header = Header::new_gnu();
        header.set_mode(0o644);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        header.set_size(contents.len() as u64);
        builder.append_data(&mut header, name, *contents).unwrap();
    }

    builder.into_inner().unwrap()
}

fn digest(blob: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(blob))
}
