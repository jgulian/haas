use std::{collections::HashMap, path::Path, process::Stdio, time::Duration};

use anyhow::{Result, ensure};
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, process::Command};

use super::{RUNNER, Runner, Session, ThreadTime};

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
