use std::{
    collections::HashMap,
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, process::Command};

use super::{RUNNER, Runner, Session};
use crate::tools::CommandTime;

async fn call(sessions: &Path, operation: Value) -> Result<Value> {
    let mut child = Command::new("python3")
        .arg("-c")
        .arg(RUNNER)
        .arg(sessions)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(operation.to_string().as_bytes()).await?;
    drop(stdin);
    let output = child.wait_with_output().await?;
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
        "argv": ["sh", "-c", "echo out; echo err >&2; pwd; exit 3"],
        "workdir": "/tmp",
    });
    let reply = run_to_exit(sessions.path(), request.clone()).await?;
    assert_eq!(
        reply,
        json!({ "output": "out\nerr\n/tmp\n", "end": 13, "exit_code": 3, "timed_out": false })
    );

    // Starting the same session again finds it instead of running the command twice.
    call(
        sessions.path(),
        json!({ "op": "start", "session": 1, "request": request }),
    )
    .await?;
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
        json!({ "tool": "shell", "argv": ["cat"], "workdir": "/", "stdin": "hello" }),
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
    let first = call(
        sessions.path(),
        json!({ "op": "read", "session": 1, "offset": 0 }),
    )
    .await?;
    assert_eq!(first["output"], "ready\n");
    assert_eq!(first["exit_code"], Value::Null);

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

    Ok(())
}

#[tokio::test]
async fn a_command_past_its_timeout_is_killed() -> Result<()> {
    let sessions = tempfile::tempdir()?;
    let reply = run_to_exit(
        sessions.path(),
        json!({ "tool": "shell", "argv": ["sleep", "10"], "workdir": "/", "timeout_ms": 200 }),
    )
    .await?;

    assert_eq!(reply["timed_out"], true);
    assert_eq!(reply["exit_code"], 137);

    Ok(())
}

#[tokio::test]
async fn a_tty_command_sees_a_terminal() -> Result<()> {
    let sessions = tempfile::tempdir()?;
    let reply = run_to_exit(
        sessions.path(),
        json!({
            "tool": "shell",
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
            json!({ "tool": "shell", "argv": argv, "workdir": "/" }),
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
    assert_eq!(call(&sessions, found(&outside)).await?, Value::Null);
    assert!(!sessions.exists(), "the lookup creates no sessions");

    Ok(())
}

/// The paths in the tarball a `snapshot` operation prints.
async fn snapshot(
    sessions: &Path,
    directory: &Path,
    include: Value,
    exclude: Value,
) -> Result<Value> {
    let operation = json!({
        "op": "snapshot", "directory": directory, "include": include, "exclude": exclude
    });
    let mut child = Command::new("python3")
        .arg("-c")
        .arg(RUNNER)
        .arg(sessions)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(operation.to_string().as_bytes()).await?;
    drop(stdin);
    let tarball = child.wait_with_output().await?;
    ensure!(tarball.status.success(), "The snapshot failed");
    let mut listing = Command::new("tar")
        .arg("tzf")
        .arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = listing.stdin.take().unwrap();
    stdin.write_all(&tarball.stdout).await?;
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
    std::os::unix::fs::symlink("README.md", directory.join("link.md"))?;
    let sessions = root.path().join("sessions");

    assert_eq!(
        snapshot(
            &sessions,
            &directory,
            json!([]),
            json!(["node_modules/", "*.log"])
        )
        .await?,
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
        snapshot(&sessions, &directory, json!(["src"]), json!(["*.log"])).await?,
        json!(["src/a/b.py", "src/main.py"])
    );
    // A slash anchors a glob at the root, and `**/` matches no directories too.
    assert_eq!(
        snapshot(
            &sessions,
            &directory,
            json!(["/src/**/*.py", "README.md"]),
            json!([])
        )
        .await?,
        json!(["README.md", "src/a/b.py", "src/main.py"])
    );
    assert_eq!(
        snapshot(&sessions, &directory, json!(["*.py"]), json!(["src/a/"])).await?,
        json!(["src/main.py"])
    );
    assert!(!sessions.exists(), "a snapshot creates no sessions");

    Ok(())
}

fn session(thread: i64, exited: bool) -> Session {
    Session {
        thread,
        offset: 0,
        exited,
    }
}

/// A runner last counted `ago`, holding `sessions`.
fn counted(ago: Duration, sessions: HashMap<u64, Session>) -> Runner {
    Runner {
        sessions,
        threads: HashMap::new(),
        counted_until: Some(Instant::now() - ago),
    }
}

#[test]
fn a_thread_accrues_command_time_once_however_many_of_its_sessions_run() {
    let mut runner = counted(
        Duration::from_secs(10),
        HashMap::from([
            (1, session(1, false)),
            (2, session(1, false)),
            (3, session(2, false)),
            (4, session(3, true)),
        ]),
    );

    let first = runner.command_time(1);
    assert!((10_000..11_000).contains(&first.total_ms), "{first:?}");
    assert_eq!(first.step_ms, first.total_ms);
    assert!((10_000..11_000).contains(&runner.command_time(2).total_ms));
    assert_eq!(
        runner.command_time(3),
        CommandTime {
            step_ms: 0,
            total_ms: 0
        },
        "a session seen to exit accrues nothing"
    );

    runner.sessions.clear();
    runner.counted_until = Some(Instant::now() - Duration::from_secs(5));
    assert_eq!(
        runner.command_time(1),
        CommandTime {
            step_ms: 0,
            total_ms: first.total_ms
        },
        "nothing accrues once no session runs"
    );
}

#[test]
fn a_restored_runner_does_not_count_the_time_it_spent_saved() {
    let mut runner = counted(
        Duration::from_secs(10),
        HashMap::from([(1, session(1, false))]),
    );
    let before = runner.command_time(1);

    let mut restored: Runner =
        serde_json::from_value(serde_json::to_value(&runner).unwrap()).unwrap();
    assert_eq!(restored.command_time(1).total_ms, before.total_ms);
    restored.counted_until = Some(Instant::now() - Duration::from_secs(3));
    let after = restored.command_time(1);
    assert!((3_000..4_000).contains(&after.step_ms), "{after:?}");
    assert_eq!(after.total_ms, before.total_ms + after.step_ms);
}
