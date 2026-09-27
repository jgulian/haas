//! Quoting and error handling for e2fsprogs' debugfs.
use anyhow::{Result, ensure};
use std::{
    ffi::OsString,
    os::unix::ffi::{OsStrExt, OsStringExt},
    path::Path,
};

/// debugfs splits requests on whitespace and lines; inside quotes, "" is a literal quote.
pub(super) fn quote_path(path: &Path) -> Result<OsString> {
    let bytes = path.as_os_str().as_bytes();
    ensure!(
        !bytes.contains(&b'\n') && !bytes.contains(&0),
        "debugfs cannot address paths containing newlines or NUL: {}",
        path.display()
    );
    let mut quoted = vec![b'"'];
    for byte in bytes {
        if *byte == b'"' {
            quoted.push(b'"');
        }
        quoted.push(*byte);
    }
    quoted.push(b'"');

    Ok(OsString::from_vec(quoted))
}

/// debugfs reports failures on stderr with exit status 0, after its banner and mode notice.
pub(super) fn errors(stderr: &[u8]) -> String {
    String::from_utf8_lossy(stderr)
        .lines()
        .filter(|line| !line.starts_with("debugfs ") && !line.contains("catastrophic mode"))
        .collect::<Vec<_>>()
        .join("\n")
}
