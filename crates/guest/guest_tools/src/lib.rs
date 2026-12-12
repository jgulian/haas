//! Guest tools' messages on the `guest_tools` channel: the host's [`Request`]s
//! and the guest's [`Reply`]s. `haas-guest-tools` is the guest's end, and the
//! `guest_tools` crate the host's.

use serde::{Deserialize, Serialize};

/// Where the images put `haas-guest-tools`. The guest's console doesn't have
/// it on its `PATH`.
pub const PATH: &str = "/usr/local/bin/haas-guest-tools";

/// What the host asks of the guest about the command it numbered `id`.
#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    /// Starts `argv` as command `id`, without waiting on it.
    Shell { id: u64, argv: Vec<String> },
    /// Gives command `id` `input`, and takes what it printed since the last
    /// `Io`.
    Io {
        id: u64,
        #[serde(with = "serde_bytes")]
        input: Vec<u8>,
    },
}

/// What the guest tells the host about the command it numbered `id`.
#[derive(Debug, Serialize, Deserialize)]
pub enum Reply {
    /// Command `id` started.
    Started { id: u64 },
    /// What command `id` printed since the last `Io`, a piece at most, and,
    /// once nothing it printed is left, its exit status, after which the guest
    /// forgets it.
    Io {
        id: u64,
        #[serde(with = "serde_bytes")]
        output: Vec<u8>,
        exit: Option<i32>,
    },
    /// Why the guest refused a request about command `id`, such as a program
    /// that isn't there or a command it doesn't know.
    Refused { id: u64, why: String },
    /// Command `id` exited and all it printed is kept, so `Io`s give its exit
    /// status once they've taken that.
    Completed { id: u64 },
}

impl Request {
    /// The command it's about.
    pub fn id(&self) -> u64 {
        match self {
            Request::Shell { id, .. } | Request::Io { id, .. } => *id,
        }
    }
}
