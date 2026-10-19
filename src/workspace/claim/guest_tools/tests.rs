use std::{
    collections::HashMap,
    ffi::OsStr,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::{Output, Stdio},
    time::Duration,
};

use anyhow::{Result, ensure};
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

use super::{FILES, RUNNER, Runner, Session, ThreadTime, refusal};
use crate::{tools::FileError, workspace::qemu::CommandOutput};

/// Runs the Python `program` on this machine as the guest would, with `arguments` and `input`
/// on stdin, and returns how it ended.
async fn python(program: &str, arguments: &[&OsStr], input: &[u8]) -> Result<Output> {
    let mut child = Command::new("python3")
        .arg("-c")
        .arg(program)
        .args(arguments)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(input).await?;
    drop(stdin);

    Ok(timeout(Duration::from_secs(10), child.wait_with_output()).await??)
}

async fn call(sessions: &Path, operation: Value) -> Result<Value> {
    let output = python(
        RUNNER,
        &[sessions.as_os_str()],
        operation.to_string().as_bytes(),
    )
    .await?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    Ok(serde_json::from_slice(&output.stdout)?)
}

/// Starts `request` as session 1 and returns its reply once it exits.
async fn run_to_exit(sessions: &Path, request: Value) -> Result<Value> {
    call(
        sessions,
        json!({ "op": "start", "session": 1, "request": request }),
    )
    .await?;
    let exited = call(sessions, json!({ "op": "wait", "session": 1, "ms": 5000 })).await?;
    ensure!(exited == json!(true), "The command did not exit");

    call(sessions, json!({ "op": "read", "session": 1, "offset": 0 })).await
}

#[tokio::test]
async fn a_command_runs_to_completion_with_merged_output_and_its_exit_code() -> Result<()> {
    let sessions = tempfile::tempdir()?;
    let request = json!({
        "tool": "shell",
        "after_exit": "kill_group",
        "argv": ["sh", "-c", "echo out; echo err >&2; pwd; exit 3"],
        "workdir": "/tmp",
    });
    let started = call(
        sessions.path(),
        json!({ "op": "start", "session": 1, "request": request }),
    )
    .await?;
    call(
        sessions.path(),
        json!({ "op": "wait", "session": 1, "ms": 5000 }),
    )
    .await?;
    let reply = call(
        sessions.path(),
        json!({ "op": "read", "session": 1, "offset": 0 }),
    )
    .await?;
    let ended = reply["ended"].as_f64().unwrap();
    assert!(ended >= started.as_f64().unwrap());
    assert_eq!(
        reply,
        json!({
            "output": "out\nerr\n/tmp\n",
            "end": 13,
            "exit_code": 3,
            "timed_out": false,
            "ended": ended,
        })
    );

    // Starting the same session again finds it instead of running the command twice.
    let restarted = call(
        sessions.path(),
        json!({ "op": "start", "session": 1, "request": request }),
    )
    .await?;
    assert_eq!(restarted, started);
    let again = call(
        sessions.path(),
        json!({ "op": "read", "session": 1, "offset": 0 }),
    )
    .await?;
    assert_eq!(again, reply);

    call(sessions.path(), json!({ "op": "remove", "session": 1 })).await?;
    call(sessions.path(), json!({ "op": "remove", "session": 1 })).await?;
    assert!(!sessions.path().join("1").exists());

    Ok(())
}

#[tokio::test]
async fn stdin_is_written_then_closed() -> Result<()> {
    let sessions = tempfile::tempdir()?;
    let reply = run_to_exit(
        sessions.path(),
        json!({
            "tool": "shell",
            "after_exit": "kill_group",
            "argv": ["cat"],
            "workdir": "/",
            "stdin": "hello",
        }),
    )
    .await?;

    assert_eq!(reply["output"], "hello");
    assert_eq!(reply["exit_code"], 0);

    Ok(())
}

#[tokio::test]
async fn a_yielded_command_keeps_running_and_takes_each_write_once() -> Result<()> {
    let sessions = tempfile::tempdir()?;
    call(
        sessions.path(),
        json!({
            "op": "start",
            "session": 1,
            "request": {
                "tool": "shell",
                "after_exit": "kill_group",
                "argv": ["sh", "-c", "echo ready; read a; read b; echo got $a $b"],
                "workdir": "/",
                "yield_time_ms": 300,
            },
        }),
    )
    .await?;
    let exited = call(
        sessions.path(),
        json!({ "op": "wait", "session": 1, "ms": 300 }),
    )
    .await?;
    assert_eq!(exited, json!(false));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let first = loop {
        let read = call(
            sessions.path(),
            json!({ "op": "read", "session": 1, "offset": 0 }),
        )
        .await?;
        if read["output"] != "" {
            break read;
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "nothing was written"
        );
    };
    assert_eq!(first["output"], "ready\n");
    assert_eq!(first["exit_code"], Value::Null);
    assert_eq!(first["ended"], Value::Null);
    let status = call(
        sessions.path(),
        json!({ "op": "status", "sessions": [1, 2] }),
    )
    .await?;
    assert_eq!(
        status["ended"],
        json!([]),
        "a running session has not ended"
    );

    for (seq, chars) in [(2, "x\n"), (2, "x\n"), (3, "y\n")] {
        call(
            sessions.path(),
            json!({ "op": "write", "session": 1, "seq": seq, "chars": chars }),
        )
        .await?;
    }
    call(
        sessions.path(),
        json!({ "op": "wait", "session": 1, "ms": 5000 }),
    )
    .await?;
    let finished = call(
        sessions.path(),
        json!({ "op": "read", "session": 1, "offset": first["end"] }),
    )
    .await?;
    assert_eq!(finished["output"], "got x y\n");
    assert_eq!(finished["exit_code"], 0);
    let status = call(
        sessions.path(),
        json!({ "op": "status", "sessions": [1, 2] }),
    )
    .await?;
    assert_eq!(status["ended"], json!([[1, finished["ended"]]]));
    assert!(status["now"].as_f64().unwrap() >= finished["ended"].as_f64().unwrap());

    Ok(())
}

#[tokio::test]
async fn a_command_past_its_timeout_is_terminated_then_killed() -> Result<()> {
    let sessions = tempfile::tempdir()?;
    let reply = run_to_exit(
        sessions.path(),
        json!({
            "tool": "shell",
            "after_exit": "kill_group",
            "argv": ["sleep", "10"],
            "workdir": "/",
            "timeout_ms": 200,
        }),
    )
    .await?;
    assert_eq!(reply["timed_out"], true);
    assert_eq!(reply["exit_code"], 143, "SIGTERM ends it");

    // A command that ignores SIGTERM is killed once the grace period passes.
    let sessions = tempfile::tempdir()?;
    let reply = run_to_exit(
        sessions.path(),
        json!({
            "tool": "shell",
            "after_exit": "kill_group",
            "argv": ["sh", "-c", "trap '' TERM; sleep 10"],
            "workdir": "/",
            "timeout_ms": 200,
        }),
    )
    .await?;
    assert_eq!(reply["timed_out"], true);
    assert_eq!(reply["exit_code"], 137);

    Ok(())
}

/// Whether process `pid` is running: it exists and is not a zombie waiting to be reaped.
fn running(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .is_ok_and(|stat| !stat.rsplit_once(") ").unwrap().1.starts_with('Z'))
}

/// Runs a shell that starts `sleep` in the background and exits with `code` under `rule`, and
/// returns that `sleep`'s PID once the shell's exit is recorded, after the rule was applied.
async fn background(rule: &str, code: i32) -> Result<u32> {
    let sessions = tempfile::tempdir()?;
    let reply = run_to_exit(
        sessions.path(),
        json!({
            "tool": "shell",
            "after_exit": rule,
            "argv": ["sh", "-c", format!("sleep 30 & echo $!; exit {code}")],
            "workdir": "/",
        }),
    )
    .await?;
    assert_eq!(reply["exit_code"], code);

    Ok(reply["output"].as_str().unwrap().trim().parse()?)
}

/// Whether process `pid` stops running within a second of being signalled.
async fn ends(pid: u32) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while running(pid) {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}

#[tokio::test]
async fn kill_group_ends_background_processes_however_the_command_exits() -> Result<()> {
    for code in [0, 1] {
        let pid = background("kill_group", code).await?;
        assert!(ends(pid).await, "exit {code}");
    }

    Ok(())
}

#[tokio::test]
async fn kill_group_on_failure_ends_background_processes_only_after_a_failure() -> Result<()> {
    // The rule was applied before the exit was recorded, so a survivor is still running.
    let survivor = background("kill_group_on_failure", 0).await?;
    let survived = running(survivor);
    std::process::Command::new("kill")
        .arg(survivor.to_string())
        .status()?;
    assert!(survived);
    let pid = background("kill_group_on_failure", 1).await?;
    assert!(ends(pid).await);

    Ok(())
}

#[tokio::test]
async fn a_tty_command_sees_a_terminal() -> Result<()> {
    let sessions = tempfile::tempdir()?;
    let reply = run_to_exit(
        sessions.path(),
        json!({
            "tool": "shell",
            "after_exit": "kill_group",
            "argv": ["sh", "-c", "test -t 0 && test -t 1 && echo tty"],
            "workdir": "/",
            "tty": true,
        }),
    )
    .await?;

    assert_eq!(reply["output"], "tty\r\n");
    assert_eq!(reply["exit_code"], 0);

    Ok(())
}

#[tokio::test]
async fn a_command_that_cannot_start_exits_127() -> Result<()> {
    for argv in [json!(["/missing/program"]), json!(["nul\u{0}byte"])] {
        let sessions = tempfile::tempdir()?;
        let reply = run_to_exit(
            sessions.path(),
            json!({ "tool": "shell", "after_exit": "kill_group", "argv": argv, "workdir": "/" }),
        )
        .await?;

        assert_eq!(reply["exit_code"], 127, "{argv}");
        assert_ne!(reply["output"], "", "{argv}");
    }

    Ok(())
}

#[tokio::test]
async fn the_git_root_is_the_nearest_directory_holding_git_or_none() -> Result<()> {
    let root = tempfile::tempdir()?;
    let sessions = root.path().join("sessions");
    let outside = root.path().join("outside/nested");
    let repository = root.path().join("repository");
    let nested = repository.join("src/deep");
    std::fs::create_dir_all(&outside)?;
    std::fs::create_dir_all(&nested)?;
    std::fs::create_dir(repository.join(".git"))?;

    let found = |directory: &Path| json!({ "op": "git_root", "directory": directory });
    assert_eq!(
        call(&sessions, found(&nested)).await?,
        json!(repository.to_str().unwrap())
    );
    assert_eq!(
        call(&sessions, found(&repository)).await?,
        json!(repository.to_str().unwrap())
    );
    // The temporary directory may itself sit in a checkout, so a directory beside the
    // repository resolves to whatever holds that directory.
    assert_eq!(
        call(&sessions, found(&outside)).await?,
        call(&sessions, found(root.path())).await?
    );
    assert_eq!(call(&sessions, found(Path::new("/"))).await?, Value::Null);
    assert!(!sessions.exists(), "the lookup creates no sessions");

    Ok(())
}

fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

#[test]
fn overlapping_commands_count_once_and_running_ones_count_up_to_now() {
    let mut time = ThreadTime::default();
    time.finish((seconds(10), seconds(20)));
    time.finish((seconds(15), seconds(30)));
    time.finish((seconds(40), seconds(45)));

    // Commands running since 42 and 55: the first overlaps the last finished one.
    assert_eq!(
        time.total(&[seconds(42), seconds(55)], seconds(60)),
        seconds(20 + 20)
    );
    // Both finish; the total keeps counting each moment once.
    time.finish((seconds(42), seconds(70)));
    time.finish((seconds(55), seconds(65)));
    assert_eq!(time.total(&[], seconds(80)), seconds(20 + 30));
}

#[test]
fn finished_commands_settle_once_nothing_running_can_overlap_them() {
    let mut time = ThreadTime::default();
    time.finish((seconds(10), seconds(20)));
    time.finish((seconds(30), seconds(40)));
    assert_eq!(time.total(&[seconds(35)], seconds(50)), seconds(10 + 20));
    assert_eq!(
        time.settled,
        seconds(10),
        "only the command before 35 settles"
    );
    assert_eq!(time.finished, vec![(seconds(30), seconds(40))]);

    // The running command finishes and nothing runs any more.
    time.finish((seconds(35), seconds(55)));
    assert_eq!(time.total(&[], seconds(60)), seconds(10 + 25));
    assert_eq!(time.settled, seconds(35));
    assert!(time.finished.is_empty());
}

#[test]
fn an_ended_session_moves_its_interval_to_its_thread() -> Result<()> {
    let mut runner = Runner {
        sessions: HashMap::from([
            (
                1,
                Session {
                    thread: 7,
                    offset: 0,
                    started: seconds(5),
                    ended: None,
                },
            ),
            (
                2,
                Session {
                    thread: 8,
                    offset: 0,
                    started: seconds(6),
                    ended: None,
                },
            ),
        ]),
        threads: HashMap::new(),
    };
    runner.end(1, seconds(9));

    assert_eq!(runner.sessions[&1].ended, Some(seconds(9)));
    assert_eq!(runner.threads[&7].finished, vec![(seconds(5), seconds(9))]);
    assert!(!runner.threads.contains_key(&8));

    // A saved runner restores with the same sessions and time.
    let restored: Runner = serde_json::from_value(serde_json::to_value(&runner)?)?;
    assert_eq!(restored.threads[&7].finished, runner.threads[&7].finished);
    assert_eq!(restored.sessions[&2].started, seconds(6));

    Ok(())
}

/// Runs `files.py` on this machine as the guest would, with `input` on stdin, and returns its
/// stdout and how it ended.
async fn files(
    operation: &str,
    directory: &Path,
    argument: &str,
    input: &[u8],
) -> Result<(Vec<u8>, Result<(), FileError>)> {
    let output = python(
        FILES,
        &[
            OsStr::new(operation),
            directory.as_os_str(),
            OsStr::new(argument),
        ],
        input,
    )
    .await?;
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
