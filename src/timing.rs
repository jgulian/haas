//! Every timing the units choose for themselves: how often they poll the database, how long
//! leases last, and how long they wait on clients and harness processes. Timings that copy an
//! upstream harness's own limits stay with that harness's tools. Imports nothing from the crate.

use std::time::Duration;

/// How often every unit re-reads the database: long polls, websockets, the harness manager and
/// the agent answerer. Nothing notifies them, so this bounds how late they see a change.
pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// How long a harness manager's claim on a thread lasts without renewal. A manager that dies
/// holding a thread releases it this long after its last renewal.
pub(crate) const THREAD_LEASE: Duration = Duration::from_secs(30);

/// How often a harness manager renews a thread lease while its session waits.
pub(crate) const THREAD_RENEW_INTERVAL: Duration = Duration::from_secs(10);

/// The longest a client may ask the log endpoint to wait for new rows, in milliseconds.
pub(crate) const LOG_MAX_WAIT_MS: u64 = 60_000;

/// How long OpenCode may take to start listening.
pub(crate) const OPENCODE_START_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a connection to OpenCode's server may take to open.
pub(crate) const OPENCODE_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long one Codex app-server call may take to answer.
pub(crate) const CODEX_CALL_TIMEOUT: Duration = Duration::from_secs(60);
