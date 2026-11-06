//! The tools every guest has, which the rest of the crate runs commands in the guest through. Its
//! program is put in the guest when the VM is made, and started after each boot.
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

#[cfg(test)]
mod tests;

use std::{
    mem,
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::Duration,
};

use async_trait::async_trait;
use base64::{Engine, prelude::BASE64_STANDARD};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::{sync::Mutex, time::timeout};

use super::Capability;
use crate::domain::{
    GuestFault, PROGRAMS,
    channel::{CheckpointedReceiver, CheckpointedSender, Sent},
    shell::{GuestCommand, GuestShell},
};

/// The most bytes of input one `io` carries. Base64 makes a line of them about 683 KiB, under the
/// channel's 1 MiB.
const MAX_INPUT: usize = 512 * 1024;

/// How long the program has to answer a request before the guest has failed.
const DEADLINE: Duration = Duration::from_secs(1);

/// The host end of the guest's tools. Its calls are never cancelled: one dropped before its answer
/// panics.
pub(crate) struct GuestTools {
    /// Held from a request until its answer.
    channel: Mutex<(CheckpointedSender<Value>, CheckpointedReceiver<Value>)>,
    /// The ID the next command gets.
    next_id: AtomicU64,
}

impl GuestTools {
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
                            channel: GuestTools::channel().into(),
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
        let broke = |detail: String| GuestFault::Protocol {
            channel: GuestTools::channel().into(),
            detail,
        };
        let mut channel = self.channel.lock().await;
        let (to_guest, from_guest) = &mut *channel;
        let not_cancelled = NotCancelled;
        let request = serde_json::to_value(request).expect("A host message is JSON");
        to_guest.send(request);
        let answer = timeout(DEADLINE, from_guest.receive()).await;
        mem::forget(not_cancelled);
        let answer = answer
            .map_err(|_| GuestFault::Deadline {
                waiting_for: "guest tools' answer".into(),
                after: DEADLINE,
            })?
            .ok_or_else(|| broke("The channel ended".into()))?;
        let Sent::Message(answer) = answer else {
            unreachable!("Nothing checkpoints a channel yet");
        };

        serde_json::from_value(answer)
            .map_err(|error| broke(format!("A message that isn't the expected one: {error}")))
    }
}

#[async_trait]
impl Capability for GuestTools {
    /// The channel it runs on, which every VM has.
    fn channel() -> &'static str {
        "guest_tools"
    }

    /// A program that's already running, with what its save kept, or the default save for one
    /// that just started.
    fn attach(
        to_guest: CheckpointedSender<Value>,
        from_guest: CheckpointedReceiver<Value>,
        save: Option<Value>,
    ) -> GuestTools {
        let save: GuestToolsSave = save.map_or_else(GuestToolsSave::default, |save| {
            serde_json::from_value(save).expect("A guest tools save is one we made")
        });

        GuestTools {
            channel: Mutex::new((to_guest, from_guest)),
            next_id: AtomicU64::new(save.next_id),
        }
    }

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        let program = include_str!("guest_tools.py");
        shell
            .write(&format!("{PROGRAMS}/guest_tools.py"), program.as_bytes())
            .await
    }

    /// Starts the program as root, after a boot.
    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault> {
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"setsid python3 -B "$0/guest_tools.py" </dev/null >"$1" 2>&1 &"#,
            PROGRAMS,
            log,
        ]);

        shell.run(&start).await?.succeeded(&start)?;

        Ok(())
    }

    /// What a save keeps. Only a checkpoint calls it, when no call runs.
    fn save(&self) -> Value {
        let save = GuestToolsSave {
            next_id: self.next_id.load(Ordering::Relaxed),
        };

        serde_json::to_value(save).expect("A guest tools save is JSON")
    }
}

/// What a save keeps of guest tools: the ID the next command gets, so IDs keep counting after a
/// restore.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct GuestToolsSave {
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
