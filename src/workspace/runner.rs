//! Runs `shell` and `write_stdin` inside the guest through `runner.py`, sent with `python3 -c`
//! over SSH, measures each thread's command time on the host clock, and copies files and
//! snapshots between the guest and the file store. Every call is safe to repeat, so a failed SSH
//! call is retried, and no runner call lasts as long as the command. Start at [`Runner`].

#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    io::Write,
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use tokio::time::sleep;
use uuid::Uuid;

use crate::{
    file_store::{FileStore, ObjectKey},
    timing::{
        FILE_TRANSFER_LIMIT, RUNNER_ATTEMPTS, RUNNER_CALL_LIMIT, RUNNER_RETRY_DELAY,
        RUNNER_WAIT_SLICE,
    },
    tools::{CommandResult, CommandTime, ShellRequest, WorkspaceResult, WriteStdinRequest},
    vm::qemu::Qemu,
};

const RUNNER: &str = include_str!("runner.py");

/// Where sessions live in the guest. `/run` is tmpfs, so they are part of guest memory.
const SESSIONS: &str = "/run/haas/sessions";

/// The guest's live command sessions and each thread's command time. A session is named by the
/// sequence index of the `shell` request that started it, so restarting that request finds it
/// instead of running the command twice. It is saved with the VM, whose memory holds the
/// sessions themselves, so a rollback rewinds command time with them.
///
/// Command time is measured on the host clock, where the agent can't touch it: a thread accrues
/// it whenever one of its sessions is running as far as the host knows, from the `shell`
/// request that started it until the host sees it exit, counting overlapping sessions once.
/// The host sees an exit while a request waits on the session, or from [`Self::poll`].
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Runner {
    sessions: HashMap<u64, Session>,
    threads: HashMap<i64, ThreadTime>,
    /// When command time was last brought up to date. Never saved, so a restored runner starts
    /// counting afresh and the time the VM spent saved, or haas spent down, adds nothing.
    #[serde(skip)]
    counted_until: Option<Instant>,
}

/// A live session.
#[derive(Clone, Serialize, Deserialize)]
struct Session {
    /// The thread whose `shell` request started it.
    thread: i64,
    /// Its output already returned, in bytes.
    offset: u64,
    /// [`Runner::poll`] saw it exit, so it no longer accrues command time, but no request has
    /// returned its exit yet.
    exited: bool,
}

/// One thread's command time.
#[derive(Clone, Copy, Default, Serialize, Deserialize)]
struct ThreadTime {
    total: Duration,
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
}

impl Runner {
    /// Starts a command, then waits for it as [`Self::collect`] does.
    ///
    /// # Errors
    /// - The runner keeps failing over SSH; the command may be running.
    pub(super) async fn shell(
        &mut self,
        vm: &Qemu,
        session: u64,
        thread: i64,
        request: &ShellRequest,
    ) -> Result<WorkspaceResult> {
        if request.argv.is_empty() {
            return Ok(WorkspaceResult::Error("argv is empty".into()));
        }

        let started = Instant::now();
        call::<Value>(
            vm,
            json!({ "op": "start", "session": session, "request": request }),
        )
        .await?;
        self.count();
        self.sessions.insert(
            session,
            Session {
                thread,
                offset: 0,
                exited: false,
            },
        );

        self.collect(vm, session, request.yield_time_ms, started)
            .await
    }

    /// Writes to a running command's stdin once per request, then waits for it as
    /// [`Self::collect`] does.
    ///
    /// # Errors
    /// - The runner keeps failing over SSH.
    pub(super) async fn write_stdin(
        &mut self,
        vm: &Qemu,
        sequence_index: i64,
        request: &WriteStdinRequest,
    ) -> Result<WorkspaceResult> {
        let session = request.session_id;
        if !self.sessions.contains_key(&session) {
            return Ok(WorkspaceResult::Error(format!("unknown session {session}")));
        }

        let started = Instant::now();
        if !request.chars.is_empty() {
            call::<Value>(
                vm,
                json!({
                    "op": "write",
                    "session": session,
                    "seq": sequence_index,
                    "chars": request.chars,
                }),
            )
            .await?;
        }

        self.collect(vm, session, Some(request.yield_time_ms), started)
            .await
    }

    /// `thread`'s command time so far, and how much it grew since the last call for `thread`,
    /// which answered its previous workspace response.
    pub(super) fn command_time(&mut self, thread: i64) -> CommandTime {
        self.count();
        let time = self.threads.entry(thread).or_default();
        let total_ms = time.total.as_millis() as u64;
        let step_ms = total_ms - time.reported_ms;
        time.reported_ms = total_ms;

        CommandTime { step_ms, total_ms }
    }

    /// Checks whether each session still running has exited, so one nobody is waiting on stops
    /// accruing command time.
    ///
    /// # Errors
    /// - The runner keeps failing over SSH.
    pub(super) async fn poll(&mut self, vm: &Qemu) -> Result<()> {
        self.count();
        let running: Vec<u64> = self
            .sessions
            .iter()
            .filter(|(_, session)| !session.exited)
            .map(|(name, _)| *name)
            .collect();
        for name in running {
            let exited: bool = call(vm, json!({ "op": "wait", "session": name, "ms": 0 })).await?;
            if exited {
                self.count();
                self.sessions
                    .get_mut(&name)
                    .expect("Only collect removes a session")
                    .exited = true;
            }
        }

        Ok(())
    }

    /// Adds the time since the last count to every thread with a session still running.
    fn count(&mut self) {
        let now = Instant::now();
        if let Some(since) = self.counted_until {
            let running: HashSet<i64> = self
                .sessions
                .values()
                .filter(|session| !session.exited)
                .map(|session| session.thread)
                .collect();
            for thread in running {
                self.threads.entry(thread).or_default().total += now - since;
            }
        }
        self.counted_until = Some(now);
    }

    /// The nearest directory at or above `directory` in the guest that holds `.git`.
    ///
    /// # Errors
    /// - The runner keeps failing over SSH.
    pub(super) async fn git_root(vm: &Qemu, directory: &str) -> Result<Option<String>> {
        call(vm, json!({ "op": "git_root", "directory": directory })).await
    }

    /// Copies the file at `path`, relative to `directory`, into the file store under a new key.
    /// A file the guest can't read is answered with an error.
    ///
    /// # Errors
    /// - SSH keeps failing, or the file store or a host temporary file fails.
    pub(super) async fn read_file(
        vm: &Qemu,
        store: &dyn FileStore,
        directory: &str,
        path: &str,
    ) -> Result<WorkspaceResult> {
        let command = format!("cd {} && cat -- {}", quote(directory), quote(path));
        copy_out(vm, store, &command, None).await
    }

    /// Copies a gzip tarball of `directory`'s files that `include` selects and `exclude`
    /// doesn't, as `runner.py`'s `snapshot` matches them, into the file store under a new key.
    ///
    /// # Errors
    /// - SSH keeps failing, or the file store or a host temporary file fails.
    pub(super) async fn snapshot(
        vm: &Qemu,
        store: &dyn FileStore,
        directory: &str,
        include: &[String],
        exclude: &[String],
    ) -> Result<WorkspaceResult> {
        let operation = json!({
            "op": "snapshot",
            "directory": directory,
            "include": include,
            "exclude": exclude,
        });
        let mut input = NamedTempFile::new()?;
        input.write_all(operation.to_string().as_bytes())?;
        input.flush()?;
        let command = format!("python3 -c {} {SESSIONS}", quote(RUNNER));
        copy_out(vm, store, &command, Some(input.path())).await
    }

    /// Copies the file-store object `key` to `path`, relative to `directory`, creating its
    /// directories. A file the guest can't write is answered with an error.
    ///
    /// # Assumptions
    /// - `key` names an object in the file store; the API checked it.
    ///
    /// # Errors
    /// - SSH keeps failing, or the file store or a host temporary file fails.
    pub(super) async fn write_file(
        vm: &Qemu,
        store: &dyn FileStore,
        directory: &str,
        path: &str,
        key: &str,
    ) -> Result<WorkspaceResult> {
        let staging = tempfile::tempdir()?;
        let blob = staging.path().join("blob");
        store.get_file(&ObjectKey::new(key)?, &blob).await?;
        let command = format!(
            "cd {} && mkdir -p -- \"$(dirname -- {path})\" && cat > {path}",
            quote(directory),
            path = quote(path),
        );
        let output =
            retried(|| vm.exec_files(&command, Some(&blob), None, FILE_TRANSFER_LIMIT)).await?;
        Ok(if output.success() {
            WorkspaceResult::Written
        } else {
            WorkspaceResult::Error(output.stderr.trim().to_owned())
        })
    }

    /// Waits until the command exits or `yield_ms` after `started` passes, then returns the
    /// output it produced since the last call. An exited command's session is removed.
    async fn collect(
        &mut self,
        vm: &Qemu,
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
                vm,
                json!({ "op": "wait", "session": session, "ms": slice.as_millis() as u64 }),
            )
            .await?;
            if exited || deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                break;
            }
        }

        let read: Output = call(
            vm,
            json!({ "op": "read", "session": session, "offset": self.sessions[&session].offset }),
        )
        .await?;
        if read.exit_code.is_some() {
            self.count();
            call::<Value>(vm, json!({ "op": "remove", "session": session })).await?;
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
/// - Every attempt fails: SSH fails or times out, the runner exits unsuccessfully, or it
///   prints something that isn't the expected reply.
async fn call<T: DeserializeOwned>(vm: &Qemu, operation: Value) -> Result<T> {
    let command = format!("python3 -c {} {SESSIONS}", quote(RUNNER));
    let input = operation.to_string();
    retried(|| async {
        let output = vm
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

/// Runs `command` in the guest with stdin from `input`, writing its stdout to a host temporary
/// file that then goes into the file store under a new key. A command that exits unsuccessfully
/// is answered with an error carrying its stderr.
///
/// # Errors
/// - SSH keeps failing, or the file store or the temporary file fails.
async fn copy_out(
    vm: &Qemu,
    store: &dyn FileStore,
    command: &str,
    input: Option<&Path>,
) -> Result<WorkspaceResult> {
    let file = NamedTempFile::new()?;
    let output =
        retried(|| vm.exec_files(command, input, Some(file.path()), FILE_TRANSFER_LIMIT)).await?;
    if !output.success() {
        return Ok(WorkspaceResult::Error(output.stderr.trim().to_owned()));
    }
    let size = std::fs::metadata(file.path())?.len();
    let key = ObjectKey::new(format!("files/{}", Uuid::new_v4()))?;
    store.put_file(&key, file.path()).await?;

    Ok(WorkspaceResult::File {
        key: key.as_str().to_owned(),
        size,
    })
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

pub(super) fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}
