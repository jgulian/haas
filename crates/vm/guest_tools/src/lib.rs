//! The tools every guest has, which the rest of the crate runs commands in the guest through. Its
//! program is put in the guest when the VM is made, and the guest's channels start it after each
//! boot.
//!
//! Note: The program is `guest_tools.py`, beside this file, and these are its messages on the
//! `guest_tools` channel. The host sends one request at a time, and waits for
//! its answer, which comes at once, since neither request waits on its command. So between calls
//! nothing is on its way, and everything about a command stays in the guest, under the ID the
//! host gave it. Input and output go as bytes:
//!
//! ```text
//! host                                              program
//! {"type": "shell", "id": 1, "argv": ["ls"]}        {"type": "started"}
//! {"type": "io", "id": 1, "input": <bytes>}         {"type": "io", "output": <bytes>, "exit": 0}
//! ```
//!
//! An `io` answer's `exit` is nil while the command runs or has output left. Either request can
//! be answered with `{"type": "refused", "why": "No such file or directory"}` instead.
//!
//! Its requests are its own types and have nothing to do with Codex.
//!
//! Diagrams, in `diagrams/`: a guest tools request.

use std::{
    mem,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::Duration,
};

use async_trait::async_trait;
use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::Mutex,
    time::{interval, timeout},
};

use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::capabilities::{Capability, SessionControl, SetupKind};
use domain::shell::GuestShell;
use domain::{DomainControl, DomainSpecification, DriveError, Fault, PROGRAMS};

/// How long the program has to answer a request before the guest has failed.
const DEADLINE: Duration = Duration::from_secs(1);

const CHANNEL: &str = "guest_tools";

/// How often `run` asks after the command it waits on.
const RUN_ASKS_EVERY: Duration = Duration::from_millis(100);

/// The host end of the guest's tools. Its calls are never cancelled: one dropped before its answer
/// panics.
#[derive(Default)]
pub struct GuestTools {
    /// Held from a request until its answer.
    channel: Option<Mutex<(CheckpointedSender<Value>, CheckpointedReceiver<Value>)>>,
    /// The ID the next command gets.
    next_id: AtomicU64,
}

impl GuestTools {
    /// Starts `argv` as root, without waiting on it, and answers with its ID, or why it wasn't
    /// started.
    pub async fn shell(&self, argv: &[&str]) -> Result<Result<u64, Refused>, Fault> {
        assert!(!argv.is_empty(), "A command names its program");
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);

        let argv = argv.iter().map(|&argument| Value::from(argument)).collect();
        let request = Value::Map(vec![
            (Value::from("type"), Value::from("shell")),
            (Value::from("id"), Value::from(id)),
            (Value::from("argv"), Value::Array(argv)),
        ]);
        let answer = match self.request(request).await? {
            Ok(answer) => answer,
            Err(refused) => return Ok(Err(refused)),
        };
        if answer["type"].as_str() != Some("started") {
            return Err(unexpected_answer());
        }

        Ok(Ok(id))
    }

    /// Runs `argv` as root until it exits, and answers with everything it printed and its exit, or
    /// why it wasn't started.
    ///
    /// TODO: Have the program send a message when a command exits, so this waits on that instead
    /// of asking every 100ms.
    pub async fn run(&self, argv: &[&str]) -> Result<Result<(Vec<u8>, i32), Refused>, Fault> {
        let id = match self.shell(argv).await? {
            Ok(id) => id,
            Err(refused) => return Ok(Err(refused)),
        };
        let mut output = Vec::new();
        let mut asks = interval(RUN_ASKS_EVERY);
        loop {
            asks.tick().await;
            let io = self.io(id, b"").await?.map_err(|_| unexpected_answer())?;
            output.extend(io.output);
            if let Some(exit) = io.exit {
                return Ok(Ok((output, exit)));
            }
        }
    }

    /// Gives command `id` `input`, and answers with what it printed since the last call. Once
    /// that's all of it and the command exited, the answer has its exit, and the program forgets
    /// `id`.
    pub async fn io(&self, id: u64, input: &[u8]) -> Result<Result<Io, Refused>, Fault> {
        let request = Value::Map(vec![
            (Value::from("type"), Value::from("io")),
            (Value::from("id"), Value::from(id)),
            (Value::from("input"), Value::from(input)),
        ]);
        let answer = match self.request(request).await? {
            Ok(answer) => answer,
            Err(refused) => return Ok(Err(refused)),
        };
        if answer["type"].as_str() != Some("io") {
            return Err(unexpected_answer());
        }
        let output = answer["output"].as_slice().ok_or_else(unexpected_answer)?;
        let exit = match &answer["exit"] {
            Value::Nil => None,
            Value::Integer(exit) => {
                let exit = exit.as_i64().ok_or_else(unexpected_answer)?;
                Some(i32::try_from(exit).map_err(|_| unexpected_answer())?)
            }
            _ => return Err(unexpected_answer()),
        };

        Ok(Ok(Io {
            output: output.to_vec(),
            exit,
        }))
    }

    /// Sends `request`, and gives the program's answer to it, or why the program refused.
    async fn request(&self, request: Value) -> Result<Result<Value, Refused>, Fault> {
        let mut channel = self
            .channel
            .as_ref()
            .expect("Guest tools is attached at boot")
            .lock()
            .await;
        let (to_guest, from_guest) = &mut *channel;
        let not_cancelled = NotCancelled;
        to_guest.send(request);
        let answer = timeout(DEADLINE, from_guest.receive()).await;
        mem::forget(not_cancelled);
        let answer = answer
            .map_err(|_| Fault::Guest("guest_tools: No answer before the deadline"))?
            .ok_or(Fault::Guest("guest_tools: The channel ended"))?;

        if answer["type"].as_str() == Some("refused") {
            let why = answer["why"].as_str().ok_or_else(unexpected_answer)?;
            return Ok(Err(Refused(why.to_owned())));
        }

        Ok(Ok(answer))
    }
}

#[async_trait]
impl Capability for GuestTools {
    type State = GuestToolsSave;

    fn setup(
        &self,
        kind: SetupKind<'_, GuestToolsSave>,
        specification: &mut dyn DomainSpecification,
    ) -> Result<(), DriveError> {
        specification.add_channel(CHANNEL);
        if let SetupKind::Startup(drive) = kind {
            drive.write(
                &Path::new(PROGRAMS).join("guest_tools.py"),
                include_bytes!("guest_tools.py"),
            )?;
        }

        Ok(())
    }

    fn attach(
        &mut self,
        state: Option<GuestToolsSave>,
        domain_control: Box<dyn DomainControl>,
        _session_control: Box<dyn SessionControl>,
    ) {
        self.channel = Some(Mutex::new(domain_control.connect_channel(CHANNEL)));
        if let Some(state) = state {
            *self.next_id.get_mut() = state.next_id;
        }
    }

    /// Nothing, since the guest's channels start its program.
    async fn start(&self, _shell: &mut dyn GuestShell, _log: &str) -> Result<(), Fault> {
        Ok(())
    }

    /// What a save keeps. Only a checkpoint calls it, when no call runs.
    fn save(&self) -> GuestToolsSave {
        GuestToolsSave {
            next_id: self.next_id.load(Ordering::Relaxed),
        }
    }
}

/// What a save keeps of guest tools: the ID the next command gets, so IDs keep counting after a
/// restore.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GuestToolsSave {
    next_id: u64,
}

/// What a command printed, stdout and stderr together, and its exit, which is 128 plus the signal
/// for a command a signal killed. It's also the program's `io` answer.
pub struct Io {
    pub output: Vec<u8>,
    pub exit: Option<i32>,
}

/// Why the program or the guest's OS refused a request, like `No such file or directory`.
#[derive(Debug)]
pub struct Refused(pub(crate) String);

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

/// The fault of a guest whose program answered with something that isn't an answer.
fn unexpected_answer() -> Fault {
    Fault::Guest("guest_tools: An answer that isn't the expected one")
}
