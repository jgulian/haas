//! The tools every guest has, which the rest of the crate runs commands in the guest through. Its
//! program is put on the guest's OS disk when the VM is made, and started after each boot.
//!
//! Note: The program is `guest_tools.py`, beside this file, and `HostMessage` and the answers are
//! its messages on the `guest_tools` channel. The host sends one request at a time, and waits for
//! its answer, which comes at once, since neither request waits on its command. So between calls
//! nothing is on its way, and everything about a command stays in the guest, under the ID the
//! host gave it. Input and output go as base64:
//!
//! ```text
//! host                    program
//! shell { id, argv }      started, or refused
//! io { id, input }        io { output, exit }, or refused
//! ```
//!
//! Its requests are its own types and have nothing to do with Codex.

use std::{
    mem,
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::Duration,
};

use base64::{Engine, prelude::BASE64_STANDARD};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{sync::Mutex, time::timeout};

use crate::domain::{
    GuestFault,
    channel::{ChannelEnd, ChannelName},
    shell::{GuestCommand, GuestShell},
};

/// Where the program is in the guest. It imports `channel.py` from beside it.
const PROGRAM: &str = "/opt/haas/guest_tools.py";
const CHANNEL: &str = "/opt/haas/channel.py";

/// The most bytes of input one `io` carries. Base64 makes a line of them about 683 KiB, under the
/// channel's 1 MiB.
const MAX_INPUT: usize = 512 * 1024;

/// How long the program has to answer a request before the guest has failed.
const DEADLINE: Duration = Duration::from_secs(1);

/// The host end of the guest's tools. Its calls are never cancelled: one dropped before its answer
/// panics.
pub(crate) struct GuestTools {
    /// Held from a request until its answer.
    channel: Mutex<ChannelEnd>,
    /// The ID the next command gets.
    next_id: AtomicU64,
}

impl GuestTools {
    /// The channel it runs on, which every VM has.
    pub(crate) fn channel() -> ChannelName {
        ChannelName("guest_tools".into())
    }

    /// Puts the program on the guest's OS disk, once, when the VM is made.
    pub(crate) async fn install(shell: &mut GuestShell) -> Result<(), GuestFault> {
        let files = [
            (PROGRAM, include_str!("guest_tools.py")),
            (CHANNEL, include_str!("../channel/channel.py")),
        ];
        for (path, contents) in files {
            let write = GuestCommand::new(&[
                "sh",
                "-c",
                r#"mkdir -p "$(dirname "$0")" && cat > "$0""#,
                path,
            ])
            .stdin(contents.as_bytes());
            shell.run_checked(&write).await?;
        }

        Ok(())
    }

    /// Starts the program as root, after a boot. It logs to the serial port.
    pub(crate) async fn start(
        shell: &mut GuestShell,
        channel: ChannelEnd,
    ) -> Result<GuestTools, GuestFault> {
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"setsid python3 -B "$0" </dev/null >/dev/ttyS0 2>&1 &"#,
            PROGRAM,
        ]);
        shell.run_checked(&start).await?;

        Ok(GuestTools::attach(channel, GuestToolsSave::default()))
    }

    /// A program that's already running, as a restored guest's is, with what its save kept.
    pub(crate) fn attach(channel: ChannelEnd, save: GuestToolsSave) -> GuestTools {
        GuestTools {
            channel: Mutex::new(channel),
            next_id: AtomicU64::new(save.next_id),
        }
    }

    /// What a save keeps. Only a checkpoint calls it, when no call runs.
    pub(crate) fn save(&self) -> GuestToolsSave {
        GuestToolsSave {
            next_id: self.next_id.load(Ordering::Relaxed),
        }
    }

    /// Starts `argv` as root, without waiting on it, and answers with its ID, or why it wasn't
    /// started.
    pub(crate) async fn shell(&self, argv: &[&str]) -> Result<Result<u64, Refused>, GuestFault> {
        assert!(!argv.is_empty(), "A command names its program");
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);

        match self.request(&HostMessage::Shell { id, argv }).await? {
            ShellAnswer::Started => Ok(Ok(id)),
            ShellAnswer::Refused(why) => Ok(Err(Refused(why))),
        }
    }

    /// Gives command `id` `input`, and answers with what it printed since the last call. Once
    /// that's all of it and the command exited, the answer has its exit, and the program forgets
    /// `id`.
    pub(crate) async fn io(
        &self,
        id: u64,
        input: &[u8],
    ) -> Result<Result<Io, Refused>, GuestFault> {
        assert!(
            input.len() <= MAX_INPUT,
            "An io's input fits in one message"
        );
        let input = BASE64_STANDARD.encode(input);

        match self.request(&HostMessage::Io { id, input: &input }).await? {
            IoAnswer::Io(IoMessage { output, exit }) => {
                let output =
                    BASE64_STANDARD
                        .decode(output)
                        .map_err(|error| GuestFault::Protocol {
                            channel: GuestTools::channel().0,
                            detail: format!("Output that isn't base64: {error}"),
                        })?;

                Ok(Ok(Io { output, exit }))
            }
            IoAnswer::Refused(why) => Ok(Err(Refused(why))),
        }
    }

    async fn request<T: DeserializeOwned>(
        &self,
        request: &HostMessage<'_>,
    ) -> Result<T, GuestFault> {
        let mut channel = self.channel.lock().await;
        let not_cancelled = NotCancelled;
        channel.send(request);
        let answer = timeout(DEADLINE, channel.receive()).await;
        mem::forget(not_cancelled);

        answer.map_err(|_| GuestFault::Deadline {
            waiting_for: "guest tools' answer".into(),
            after: DEADLINE,
        })?
    }
}

/// What a save keeps of guest tools: the ID the next command gets, so IDs keep counting after a
/// restore.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct GuestToolsSave {
    next_id: u64,
}

/// What a command printed, stdout and stderr together, and its exit, which is 128 plus the signal
/// for a command a signal killed.
pub(crate) struct Io {
    pub(crate) output: Vec<u8>,
    pub(crate) exit: Option<i32>,
}

/// Why the program or the guest's OS refused a request, like `No such file or directory`.
#[derive(Debug)]
pub(crate) struct Refused(pub(crate) String);

/// Panics if the request it's made for is dropped before its answer, which would leave that answer
/// for the next request.
struct NotCancelled;

impl Drop for NotCancelled {
    fn drop(&mut self) {
        if !thread::panicking() {
            panic!("A guest tools call is never cancelled");
        }
    }
}

/// What the host asks the program.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum HostMessage<'a> {
    Shell {
        id: u64,
        argv: &'a [&'a str],
    },
    /// Its input is base64.
    Io {
        id: u64,
        input: &'a str,
    },
}

/// The answer to a `Shell`.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ShellAnswer {
    Started,
    Refused(String),
}

/// The answer to an `Io`.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum IoAnswer {
    Io(IoMessage),
    Refused(String),
}

/// An `Io` as the program sends it, its output in base64.
#[derive(Deserialize)]
struct IoMessage {
    output: String,
    exit: Option<i32>,
}
