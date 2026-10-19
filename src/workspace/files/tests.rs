use std::{
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::Stdio,
    time::Duration,
};

use anyhow::Result;
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

use super::{FILES, refusal};
use crate::{tools::FileError, workspace::vm::CommandOutput};

/// Runs `files.py` on this machine as the guest would, with `input` on stdin, and returns its
/// stdout and how it ended.
async fn files(
    operation: &str,
    directory: &Path,
    argument: &str,
    input: &[u8],
) -> Result<(Vec<u8>, Result<(), FileError>)> {
    let mut child = Command::new("python3")
        .arg("-c")
        .arg(FILES)
        .arg(operation)
        .arg(directory)
        .arg(argument)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(input).await?;
    drop(stdin);
    let output = timeout(Duration::from_secs(10), child.wait_with_output()).await??;
    let ended = refusal(CommandOutput {
        stdout: String::new(),
        stderr: String::from_utf8(output.stderr)?,
        exit_code: output.status.code().unwrap(),
    })?;

    Ok((output.stdout, ended))
}

async fn read(directory: &Path, path: &str) -> Result<Result<Vec<u8>, FileError>> {
    let (stdout, ended) = files("read", directory, path, b"").await?;

    Ok(ended.map(|()| stdout))
}

async fn write(directory: &Path, path: &str, data: &[u8]) -> Result<Result<(), FileError>> {
    Ok(files("write", directory, path, data).await?.1)
}

#[tokio::test]
async fn a_read_prints_a_regular_file_and_refuses_everything_else() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    std::fs::write(root.join("a.txt"), "contents")?;
    std::fs::create_dir(root.join("dir"))?;
    symlink("loop", root.join("loop"))?;
    rustix::fs::mknodat(
        rustix::fs::CWD,
        root.join("fifo"),
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::from_raw_mode(0o600),
        0,
    )?;

    assert_eq!(read(root, "a.txt").await?, Ok(b"contents".to_vec()));
    assert_eq!(read(root, "missing").await?, Err(FileError::Missing));
    assert_eq!(read(root, "dir").await?, Err(FileError::IsDirectory));
    assert_eq!(read(root, "a.txt/b").await?, Err(FileError::NotDirectory));
    assert_eq!(read(root, "loop").await?, Err(FileError::SymlinkLoop));
    assert_eq!(
        read(root, &"n".repeat(300)).await?,
        Err(FileError::NameTooLong)
    );
    // Neither blocks waiting for a writer nor streams forever.
    assert_eq!(read(root, "fifo").await?, Err(FileError::NotRegularFile));
    assert_eq!(
        read(root, "/dev/zero").await?,
        Err(FileError::NotRegularFile)
    );

    Ok(())
}

#[tokio::test]
async fn a_read_tells_a_path_it_cannot_search_from_a_file_it_cannot_open() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    std::fs::create_dir(root.join("closed"))?;
    std::fs::write(root.join("closed/a.txt"), "hidden")?;
    std::fs::write(root.join("unreadable.txt"), "hidden")?;
    std::fs::set_permissions(
        root.join("unreadable.txt"),
        PermissionsExt::from_mode(0o000),
    )?;
    std::fs::set_permissions(root.join("closed"), PermissionsExt::from_mode(0o000))?;
    // Permissions don't bind root, so the tests must run as another user.
    assert!(
        std::fs::read(root.join("unreadable.txt")).is_err(),
        "the tests run as root"
    );
    assert_eq!(
        read(root, "closed/a.txt").await?,
        Err(FileError::SearchDenied)
    );
    assert_eq!(
        read(root, "unreadable.txt").await?,
        Err(FileError::PermissionDenied)
    );
    std::fs::set_permissions(root.join("closed"), PermissionsExt::from_mode(0o755))?;

    Ok(())
}

#[tokio::test]
async fn a_write_replaces_the_file_whole_creating_its_directories() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();

    assert_eq!(write(root, "a/b/new.txt", b"new").await?, Ok(()));
    assert_eq!(std::fs::read(root.join("a/b/new.txt"))?, b"new");

    let script = root.join("run.sh");
    std::fs::write(&script, "old")?;
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o751))?;
    assert_eq!(write(root, "run.sh", b"replaced").await?, Ok(()));
    assert_eq!(std::fs::read(&script)?, b"replaced");
    assert_eq!(
        std::fs::metadata(&script)?.permissions().mode() & 0o7777,
        0o751
    );

    // A symbolic link is written through, not replaced.
    symlink("run.sh", root.join("link.sh"))?;
    assert_eq!(write(root, "link.sh", b"through").await?, Ok(()));
    assert_eq!(std::fs::read(&script)?, b"through");
    assert!(std::fs::symlink_metadata(root.join("link.sh"))?.is_symlink());

    let mut names: Vec<_> = std::fs::read_dir(root)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<_, _>>()?;
    names.sort();
    assert_eq!(names, ["a", "link.sh", "run.sh"], "no staged file is left");

    Ok(())
}

#[tokio::test]
async fn a_write_is_refused_where_no_file_can_go() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    std::fs::create_dir(root.join("dir"))?;
    std::fs::write(root.join("file"), "kept")?;

    assert_eq!(write(root, "dir", b"x").await?, Err(FileError::IsDirectory));
    assert_eq!(
        write(root, "file/child", b"x").await?,
        Err(FileError::NotDirectory)
    );
    assert_eq!(
        write(root, "file/deeper/child", b"x").await?,
        Err(FileError::NotDirectory)
    );
    assert_eq!(std::fs::read(root.join("file"))?, b"kept");

    Ok(())
}

/// The paths in the tarball a `snapshot` operation prints.
async fn snapshot(directory: &Path, include: Value, exclude: Value) -> Result<Value> {
    let options = json!({ "include": include, "exclude": exclude }).to_string();
    let (tarball, ended) = files("snapshot", directory, &options, b"").await?;
    assert_eq!(ended, Ok(()), "The snapshot failed");
    let mut listing = Command::new("tar")
        .arg("tzf")
        .arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = listing.stdin.take().unwrap();
    stdin.write_all(&tarball).await?;
    drop(stdin);
    let listed = listing.wait_with_output().await?;

    Ok(json!(
        String::from_utf8(listed.stdout)?
            .lines()
            .collect::<Vec<_>>()
    ))
}

#[tokio::test]
async fn a_snapshot_holds_what_gitignore_style_globs_include_and_not_what_they_exclude()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("workspace");
    for file in [
        "README.md",
        "src/main.py",
        "src/a/b.py",
        "src/a/run.log",
        "node_modules/x/i.js",
        "build/out.bin",
    ] {
        let path = directory.join(file);
        std::fs::create_dir_all(path.parent().unwrap())?;
        std::fs::write(path, file)?;
    }
    symlink("README.md", directory.join("link.md"))?;

    assert_eq!(
        snapshot(&directory, json!([]), json!(["node_modules/", "*.log"])).await?,
        json!([
            "README.md",
            "build/out.bin",
            "link.md",
            "src/a/b.py",
            "src/main.py"
        ])
    );
    // A directory an include names covers everything inside it.
    assert_eq!(
        snapshot(&directory, json!(["src"]), json!(["*.log"])).await?,
        json!(["src/a/b.py", "src/main.py"])
    );
    // A slash anchors a glob at the root, and `**/` matches no directories too.
    assert_eq!(
        snapshot(&directory, json!(["/src/**/*.py", "README.md"]), json!([])).await?,
        json!(["README.md", "src/a/b.py", "src/main.py"])
    );
    assert_eq!(
        snapshot(&directory, json!(["*.py"]), json!(["src/a/"])).await?,
        json!(["src/main.py"])
    );

    Ok(())
}
