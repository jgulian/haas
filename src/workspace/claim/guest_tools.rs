//! Runs `shell` and `write_stdin` inside the guest through `runner.py`, sent with `python3 -c`
//! through [`Guest`], and measures each thread's command time on the guest's clock. Every call is safe to
//! repeat, so a failed call is retried, and no runner call lasts as long as the command.
//! Start at [`Runner`].
//!
//! Copies files and snapshots between the guest's workspace and the file store through
//! `files.py`, sent with `python3 -c` through [`Guest`], and turns what the workspace's files refuse
//! into a [`FileError`] answer. Uses the runner's retries, since every copy is safe to repeat.
//! Start at [`read_file`].

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    future::Future,
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use tokio::time::sleep;
use tracing::instrument;
use uuid::Uuid;

use crate::{
    database::SequenceIndex,
    file_store::{FileStore, ObjectKey},
    timing::{
        FILE_TRANSFER_LIMIT, RUNNER_ATTEMPTS, RUNNER_CALL_LIMIT, RUNNER_RETRY_DELAY,
        RUNNER_WAIT_SLICE,
    },
    tools::{
        CommandResult, CommandTime, FileError, ShellRequest, WorkspaceResult, WriteStdinRequest,
    },
    workspace::qemu::{CommandOutput, Guest, quote},
};

const RUNNER: &str = include_str!("guest_tools/runner.py");

/// Where sessions live in the guest. `/run` is tmpfs, so they are part of guest memory.
const SESSIONS: &str = "/run/haas/sessions";

const FILES: &str = include_str!("guest_tools/files.py");

/// The exit code `files.py` uses for a refused read or write.
const REFUSED: i32 = 3;

/// The guest's live command sessions and each thread's command time. A session is named by the
/// sequence index of the `shell` request that started it, so restarting that request finds it
/// instead of running the command twice. It is saved with the VM, whose memory holds the
/// sessions themselves, so a rollback rewinds command time with them.
///
/// Command time is measured on the guest's monotonic clock, which skips the time the VM spends
/// saved: a thread accrues it from when one of its commands started until it exited, counting
/// overlapping commands once. The guest stamps both ends, so learning of an exit late costs
/// nothing.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(in crate::workspace) struct Runner {
    sessions: HashMap<u64, Session>,
    threads: HashMap<i64, ThreadTime>,
}

/// A live session.
#[derive(Clone, Serialize, Deserialize)]
struct Session {
    /// The thread whose `shell` request started it.
    thread: i64,
    /// Its output already returned, in bytes.
    offset: u64,
    /// When the command started, on the guest's clock.
    started: Duration,
    /// When the command exited, once the host learned it. Its interval then belongs to its
    /// thread's [`ThreadTime`], though no request has returned its exit yet.
    ended: Option<Duration>,
}

/// One thread's command time: the union of its commands' intervals on the guest's clock.
#[derive(Clone, Default, Serialize, Deserialize)]
struct ThreadTime {
    /// The length of finished intervals that end before anything still running started, so
    /// nothing can overlap them any more.
    settled: Duration,
    /// The other finished intervals, as `(start, end)`, disjoint and sorted.
    finished: Vec<(Duration, Duration)>,
    /// The `total_ms` of the thread's last workspace response.
    reported_ms: u64,
}

/// What a `read` call returns.
#[derive(Deserialize)]
struct Output {
    output: String,
    end: u64,
    exit_code: Option<i32>,
    timed_out: bool,
    /// When the command exited, in seconds on the guest's clock.
    ended: Option<f64>,
}

/// What a `status` call returns: the guest's clock now, and when each exited session ended, all
/// in seconds.
#[derive(Deserialize)]
struct Status {
    now: f64,
    ended: Vec<(u64, f64)>,
}

impl Runner {
    /// Starts a command, then waits for it as [`Self::collect`] does.
    ///
    /// # Errors
    /// - The runner keeps failing; the command may be running.
    pub(super) async fn shell(
        &mut self,
        guest: &Guest,
        session: u64,
        thread: i64,
        request: &ShellRequest,
    ) -> Result<WorkspaceResult> {
        if request.argv.is_empty() {
            return Ok(WorkspaceResult::Error("argv is empty".into()));
        }

        let started = Instant::now();
        let guest_started: f64 = call(
            guest,
            json!({ "op": "start", "session": session, "request": request }),
        )
        .await?;
        self.sessions.insert(
            session,
            Session {
                thread,
                offset: 0,
                started: Duration::from_secs_f64(guest_started),
                ended: None,
            },
        );

        self.collect(guest, session, request.yield_time_ms, started)
            .await
    }

    /// Writes to a running command's stdin once per request, then waits for it as
    /// [`Self::collect`] does.
    ///
    /// # Errors
    /// - The runner keeps failing.
    pub(super) async fn write_stdin(
        &mut self,
        guest: &Guest,
        sequence_index: SequenceIndex,
        request: &WriteStdinRequest,
    ) -> Result<WorkspaceResult> {
        let session = request.session_id;
        if !self.sessions.contains_key(&session) {
            return Ok(WorkspaceResult::Error(format!("unknown session {session}")));
        }

        let started = Instant::now();
        if !request.chars.is_empty() {
            call::<Value>(
                guest,
                json!({
                    "op": "write",
                    "session": session,
                    "seq": sequence_index,
                    "chars": request.chars,
                }),
            )
            .await?;
        }

        self.collect(guest, session, Some(request.yield_time_ms), started)
            .await
    }

    /// `thread`'s command time so far, and how much it grew since the last call for `thread`,
    /// which answered its previous workspace response.
    ///
    /// # Errors
    /// - The runner keeps failing.
    pub(super) async fn command_time(&mut self, guest: &Guest, thread: i64) -> Result<CommandTime> {
        let now = self.refresh(guest).await?;
        let open: Vec<Duration> = self
            .sessions
            .values()
            .filter(|session| session.thread == thread && session.ended.is_none())
            .map(|session| session.started)
            .collect();
        let time = self.threads.entry(thread).or_default();
        let total_ms = time.total(&open, now).as_millis() as u64;
        // A command that exits while `status` runs can end a moment before the `now` it was
        // counted up to, so the total may dip by under a millisecond; it is reported as it was.
        let step_ms = total_ms.saturating_sub(time.reported_ms);
        time.reported_ms += step_ms;

        Ok(CommandTime {
            step_ms,
            total_ms: time.reported_ms,
        })
    }

    /// Whether any command still runs in the guest, as far as its sessions show; a command's
    /// background jobs that outlive it don't count.
    ///
    /// # Errors
    /// - The runner keeps failing.
    pub(super) async fn running(&mut self, guest: &Guest) -> Result<bool> {
        self.refresh(guest).await?;

        Ok(self
            .sessions
            .values()
            .any(|session| session.ended.is_none()))
    }

    /// Learns which running sessions have exited and records their ends, returning the guest's
    /// clock now.
    ///
    /// # Errors
    /// - The runner keeps failing.
    async fn refresh(&mut self, guest: &Guest) -> Result<Duration> {
        let running: Vec<u64> = self
            .sessions
            .iter()
            .filter(|(_, session)| session.ended.is_none())
            .map(|(name, _)| *name)
            .collect();
        let status: Status = call(guest, json!({ "op": "status", "sessions": running })).await?;
        for (name, ended) in status.ended {
            self.end(name, Duration::from_secs_f64(ended));
        }

        Ok(Duration::from_secs_f64(status.now))
    }

    /// Records that session `name` exited at `ended`, moving its interval to its thread.
    fn end(&mut self, name: u64, ended: Duration) {
        let session = self
            .sessions
            .get_mut(&name)
            .expect("Only collect removes a session");
        session.ended = Some(ended);
        self.threads
            .entry(session.thread)
            .or_default()
            .finish((session.started, ended));
    }

    /// The nearest directory at or above `directory` in the guest that holds `.git`.
    ///
    /// # Errors
    /// - The runner keeps failing.
    pub(super) async fn git_root(guest: &Guest, directory: &str) -> Result<Option<String>> {
        call(guest, json!({ "op": "git_root", "directory": directory })).await
    }

    /// Waits until the command exits or `yield_ms` after `started` passes, then returns the
    /// output it produced since the last call. An exited command's session is removed.
    async fn collect(
        &mut self,
        guest: &Guest,
        session: u64,
        yield_ms: Option<u64>,
        started: Instant,
    ) -> Result<WorkspaceResult> {
        let deadline = yield_ms.map(|ms| started + Duration::from_millis(ms));
        loop {
            let slice = deadline.map_or(RUNNER_WAIT_SLICE, |deadline| {
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(RUNNER_WAIT_SLICE)
            });
            let exited: bool = call(
                guest,
                json!({ "op": "wait", "session": session, "ms": slice.as_millis() as u64 }),
            )
            .await?;
            if exited || deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                break;
            }
        }

        let read: Output = call(
            guest,
            json!({ "op": "read", "session": session, "offset": self.sessions[&session].offset }),
        )
        .await?;
        if read.exit_code.is_some() {
            if self.sessions[&session].ended.is_none() {
                let ended = read.ended.expect("An exited command has an end");
                self.end(session, Duration::from_secs_f64(ended));
            }
            call::<Value>(guest, json!({ "op": "remove", "session": session })).await?;
            self.sessions.remove(&session);
        } else {
            self.sessions
                .get_mut(&session)
                .expect("The session is live")
                .offset = read.end;
        }

        Ok(WorkspaceResult::Command(CommandResult {
            output: read.output,
            exit_code: read.exit_code,
            session_id: read.exit_code.is_none().then_some(session),
            timed_out: read.timed_out,
            wall_time_ms: started.elapsed().as_millis() as u64,
        }))
    }
}

/// Runs one runner operation and reads its JSON reply.
///
/// # Errors
/// - Every attempt fails: the guest fails or the call times out, the runner exits unsuccessfully, or it
///   prints something that isn't the expected reply.
#[instrument(skip_all)]
async fn call<T: DeserializeOwned>(guest: &Guest, operation: Value) -> Result<T> {
    let command = python(RUNNER, &[SESSIONS]);
    let input = operation.to_string();
    retried(|| async {
        let output = guest
            .exec_with_input(&command, input.as_bytes(), Some(RUNNER_CALL_LIMIT))
            .await?;
        ensure!(
            output.success(),
            "The runner failed (exit {}): {}",
            output.exit_code,
            output.stderr
        );

        serde_json::from_str(&output.stdout).context("Read the runner's reply")
    })
    .await
}

/// Runs `attempt` until it succeeds or has failed [`RUNNER_ATTEMPTS`] times, waiting
/// [`RUNNER_RETRY_DELAY`] between attempts. Every attempt must be safe to repeat.
///
/// # Errors
/// - The last attempt's error.
async fn retried<T, F, Fut>(mut attempt: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut tried = 1;
    loop {
        match attempt().await {
            Err(error) if tried < RUNNER_ATTEMPTS => {
                tracing::warn!("Guest call {tried} failed: {error:#}");
                tried += 1;
                sleep(RUNNER_RETRY_DELAY).await;
            }
            done => return done,
        }
    }
}

impl ThreadTime {
    /// Adds a finished command's `(start, end)` interval.
    fn finish(&mut self, interval: (Duration, Duration)) {
        self.finished.push(interval);
        self.finished = union(std::mem::take(&mut self.finished));
    }

    /// The thread's command time at `now`, with its commands still running since `open`. Settles
    /// the finished intervals nothing can overlap any more.
    fn total(&mut self, open: &[Duration], now: Duration) -> Duration {
        let horizon = open.iter().copied().fold(now, Duration::min);
        let unsettled = self.finished.partition_point(|(_, end)| *end <= horizon);
        for (start, end) in self.finished.drain(..unsettled) {
            self.settled += end - start;
        }

        let mut intervals = self.finished.clone();
        intervals.extend(open.iter().map(|started| (*started, now.max(*started))));

        self.settled
            + union(intervals)
                .into_iter()
                .map(|(start, end)| end - start)
                .sum::<Duration>()
    }
}

/// `intervals` merged into disjoint ones, sorted by start.
fn union(mut intervals: Vec<(Duration, Duration)>) -> Vec<(Duration, Duration)> {
    intervals.sort_unstable();
    let mut merged: Vec<(Duration, Duration)> = Vec::with_capacity(intervals.len());
    for (start, end) in intervals {
        match merged.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }

    merged
}

/// The `sh` command that runs the Python `program` with `python3 -c`, passing it `arguments`,
/// each quoted as one word.
fn python(program: &str, arguments: &[&str]) -> String {
    let mut command = format!("python3 -c {}", quote(program));
    for argument in arguments {
        command.push(' ');
        command.push_str(&quote(argument));
    }

    command
}

/// Copies the regular file at `path`, relative to `directory`, into the file store under a new
/// key. What the workspace's files refuse is answered with a [`FileError`].
///
/// # Errors
/// - The guest keeps failing or `files.py` fails some other way, or the file store or a host
///   temporary file fails.
pub(super) async fn read_file(
    guest: &Guest,
    store: &dyn FileStore,
    directory: &str,
    path: &str,
) -> Result<WorkspaceResult> {
    let file = NamedTempFile::new()?;
    let command = command("read", directory, path);
    let output = retried(|| async {
        refusal(
            guest
                .exec_files(&command, None, Some(file.path()), FILE_TRANSFER_LIMIT)
                .await?,
        )
    })
    .await?;
    if let Err(refused) = output {
        return Ok(WorkspaceResult::FileError(refused));
    }

    stored(store, file.path()).await
}

/// Replaces the file at `path`, relative to `directory`, with the file-store object `key`,
/// creating its directories. A failed write leaves the old file whole. What the workspace's
/// files refuse is answered with a [`FileError`].
///
/// # Assumptions
/// - `key` names an object in the file store; the API checked it.
///
/// # Errors
/// - The guest keeps failing or `files.py` fails some other way, or the file store or a host
///   temporary file fails.
#[instrument(skip_all)]
pub(super) async fn write_file(
    guest: &Guest,
    store: &dyn FileStore,
    directory: &str,
    path: &str,
    key: &str,
) -> Result<WorkspaceResult> {
    let staging = tempfile::tempdir()?;
    let blob = staging.path().join("blob");
    store.get_file(&ObjectKey::new(key)?, &blob).await?;
    let command = command("write", directory, path);
    let output = retried(|| async {
        refusal(
            guest
                .exec_files(&command, Some(&blob), None, FILE_TRANSFER_LIMIT)
                .await?,
        )
    })
    .await?;

    Ok(match output {
        Ok(()) => WorkspaceResult::Written,
        Err(refused) => WorkspaceResult::FileError(refused),
    })
}

/// Copies a gzip tarball of `directory`'s files that `include` selects and `exclude`
/// doesn't, as `files.py`'s `files` matches them, into the file store under a new key. A
/// snapshot the guest fails is answered with an error carrying its stderr.
///
/// # Errors
/// - The guest keeps failing, or the file store or a host temporary file fails.
pub(super) async fn snapshot(
    guest: &Guest,
    store: &dyn FileStore,
    directory: &str,
    include: &[String],
    exclude: &[String],
) -> Result<WorkspaceResult> {
    let file = NamedTempFile::new()?;
    let options = json!({ "include": include, "exclude": exclude }).to_string();
    let command = command("snapshot", directory, &options);
    let output =
        retried(|| guest.exec_files(&command, None, Some(file.path()), FILE_TRANSFER_LIMIT))
            .await?;
    if !output.success() {
        return Ok(WorkspaceResult::Error(output.stderr.trim().to_owned()));
    }

    stored(store, file.path()).await
}

fn command(operation: &str, directory: &str, argument: &str) -> String {
    python(FILES, &[operation, directory, argument])
}

/// Reads how a `read` or `write` ended: done, or refused with a [`FileError`].
///
/// # Errors
/// - `files.py` failed in a way that isn't a refusal; the caller retries it.
fn refusal(output: CommandOutput) -> Result<Result<(), FileError>> {
    match output.exit_code {
        0 => Ok(Ok(())),
        REFUSED => {
            Ok(Err(serde_json::from_str(&output.stderr)
                .context("Read the refusal files.py printed")?))
        }
        code => bail!("files.py failed (exit {code}): {}", output.stderr),
    }
}

/// Puts the host file at `path` into the file store under a new key.
///
/// # Errors
/// - The file store or the host file fails.
async fn stored(store: &dyn FileStore, path: &Path) -> Result<WorkspaceResult> {
    let size = std::fs::metadata(path)?.len();
    let key = ObjectKey::new(format!("files/{}", Uuid::new_v4()))?;
    store.put_file(&key, path).await?;

    Ok(WorkspaceResult::File {
        key: key.as_str().to_owned(),
        size,
    })
}
