//! Every timing the units choose for themselves: how long leases last, how long they wait on
//! clients, harness processes and workspace VMs, and the wall clock the harnesses and their
//! manager share. Timings that copy an upstream harness's own limits stay with that harness's
//! tools. Imports nothing from the crate.

// TODO: these are all very bad, and we should not be using timing a lot.
// We should hope for more things to have triggers and events, so we don't
// keep checking things.
// Timeouts are generally ok, but we should be making sure we test either side
// of a timeout, not whether the timeout is correct. An idle timeout, such as
// hibernating a workspace with no work for a while, is close to a timeout and
// is fine too.

use std::time::{Duration, Instant};

use chrono::Utc;

/// How long a harness manager's claim on a thread lasts without renewal. A manager that dies
/// holding a thread releases it this long after its last renewal.
pub(crate) const THREAD_LEASE: Duration = Duration::from_secs(30);

/// How often a harness manager renews a thread lease while its session waits.
pub(crate) const THREAD_RENEW_INTERVAL: Duration = Duration::from_secs(10);

/// How long one step of a Codex `exec` script may run before its cell is stopped, so a runaway
/// script cannot hold its session forever.
pub(crate) const CODE_MODE_STEP_BUDGET: Duration = Duration::from_secs(10);

/// How long a workspace service's claim on a workspace lasts without renewal. A service that
/// dies holding a workspace releases it this long after its last renewal.
pub(crate) const WORKSPACE_LEASE: Duration = Duration::from_secs(30);

/// How often a workspace service renews its workspace lease.
pub(crate) const WORKSPACE_RENEW_INTERVAL: Duration = Duration::from_secs(10);

/// The longest a workspace's setup script may run.
pub(crate) const WORKSPACE_SETUP_LIMIT: Duration = Duration::from_secs(1800);

/// The longest a booting workspace VM's guest takes to say it is ready.
pub(crate) const GUEST_BOOT_LIMIT: Duration = Duration::from_secs(120);

/// The longest a restored workspace VM's guest takes to open its connection again.
pub(crate) const GUEST_RESUME_LIMIT: Duration = Duration::from_secs(60);

/// The longest one workspace runner call waits for a command to exit.
pub(crate) const RUNNER_WAIT_SLICE: Duration = Duration::from_secs(5);

/// The limit for one workspace runner call: a wait slice plus starting the runner.
pub(crate) const RUNNER_CALL_LIMIT: Duration = Duration::from_secs(30);

/// The limit for copying one file or snapshot into or out of the guest.
pub(crate) const FILE_TRANSFER_LIMIT: Duration = Duration::from_secs(600);

/// Runner calls made before a failure counts as the workspace VM being gone.
pub(crate) const RUNNER_ATTEMPTS: u32 = 3;

/// How long a workspace waits before retrying a failed runner call.
pub(crate) const RUNNER_RETRY_DELAY: Duration = Duration::from_secs(1);

/// How long OpenCode may take to start listening.
pub(crate) const OPENCODE_START_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a connection to OpenCode's server may take to open.
pub(crate) const OPENCODE_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The current time in Unix milliseconds: what harnesses log as event times and wake times, and
/// what the harness manager compares wake times with.
pub(crate) fn unix_millis() -> u64 {
    u64::try_from(Utc::now().timestamp_millis()).unwrap_or_default()
}

/// The instant at `unix_millis`, a wall-clock time as [`unix_millis`] gives it, or now if that has
/// passed.
pub(crate) fn instant_at(unix_millis: u64) -> Instant {
    Instant::now() + Duration::from_millis(unix_millis.saturating_sub(self::unix_millis()))
}

/// How long one Codex app-server call may take to answer.
pub(crate) const CODEX_CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// How long Codex may take to list the tools `exec` offers through a throwaway thread.
pub(crate) const CODEX_PROBE_TIMEOUT: Duration = Duration::from_secs(60);
