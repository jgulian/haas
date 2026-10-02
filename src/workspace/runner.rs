//! Runs `shell` and `write_stdin` inside the guest through `runner.py`, sent with `python3 -c`
//! over SSH. Every runner call is short and safe to repeat, so a failed SSH call is retried
//! and no call lasts as long as the command. Start at [`Runner`].

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::time::sleep;

use crate::{
    timing::{RUNNER_ATTEMPTS, RUNNER_CALL_LIMIT, RUNNER_RETRY_DELAY, RUNNER_WAIT_SLICE},
    tools::{CommandResult, ShellRequest, WorkspaceResult, WriteStdinRequest},
    vm::qemu::Qemu,
};

const RUNNER: &str = include_str!("runner.py");

/// Where sessions live in the guest. `/run` is tmpfs, so they are part of guest memory.
const SESSIONS: &str = "/run/haas/sessions";

/// The guest's live command sessions. A session is named by the sequence index of the
/// `shell` request that started it, so restarting that request finds it instead of running
/// the command twice. It is saved with the VM, whose memory holds the sessions themselves.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct Runner {
    /// Each live session's output already returned, in bytes.
    offsets: HashMap<u64, u64>,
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
        self.offsets.insert(session, 0);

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
        if !self.offsets.contains_key(&session) {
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

    /// The nearest directory at or above `directory` in the guest that holds `.git`.
    ///
    /// # Errors
    /// - The runner keeps failing over SSH.
    pub(super) async fn git_root(vm: &Qemu, directory: &str) -> Result<Option<String>> {
        call(vm, json!({ "op": "git_root", "directory": directory })).await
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
            json!({ "op": "read", "session": session, "offset": self.offsets[&session] }),
        )
        .await?;
        if read.exit_code.is_some() {
            call::<Value>(vm, json!({ "op": "remove", "session": session })).await?;
            self.offsets.remove(&session);
        } else {
            self.offsets.insert(session, read.end);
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

/// Runs one runner operation, retrying failed attempts.
///
/// # Errors
/// - Every attempt fails: SSH fails or times out, the runner exits unsuccessfully, or it
///   prints something that isn't the expected reply.
async fn call<T: DeserializeOwned>(vm: &Qemu, operation: Value) -> Result<T> {
    let command = format!("python3 -c {} {SESSIONS}", quote(RUNNER));
    let input = operation.to_string();
    let mut attempt = 1;
    loop {
        let replied = async {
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
        }
        .await;
        match replied {
            Err(error) if attempt < RUNNER_ATTEMPTS => {
                tracing::warn!("Runner call {attempt} failed: {error:#}");
                attempt += 1;
                sleep(RUNNER_RETRY_DELAY).await;
            }
            replied => return replied,
        }
    }
}

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}
