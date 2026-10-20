use anyhow::{Context, Result, bail};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::{path::Path, time::Duration};
use tokio::{
    fs::File,
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    sync::Mutex,
};

use super::super::host::OP_TIMEOUT;
use crate::workspace::channel::{ChannelEnd, ChannelSender};

#[derive(Debug)]
pub struct CommandOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}

impl CommandOutput {
    pub fn success(&self) -> bool {
        self.exit_code == 0
    }
}

/// Single-quotes `text` as one word for `sh`.
pub(crate) fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}

/// The channel commands run on.
pub(super) const EXEC: &str = "exec";

/// The most stdin bytes one message carries; base64 makes a line of them about 64 KiB.
const STDIN_CHUNK: usize = 48 * 1024;

/// A running VM's guest, for running commands in it as the image's guest user, through
/// haas-agent on the `exec` channel. Callers borrow it from the VM, so no save can stop the
/// guest while a command runs, and no request is outstanding across a save.
///
/// One command runs at a time. Its messages, each tagged with the request's random `id`:
/// - host: [`Start`], then [`Stdin`] chunks, then [`StdinEnd`];
/// - guest: [`Reply`]s with `stdout` or `stderr` chunks, then one with `exit`.
///
/// A reply to an earlier call that stopped waiting carries another `id` and is dropped. The
/// `id` is random, so a reply left from before a restore can't match a new call either.
pub struct Guest {
    exec: Mutex<ChannelEnd>,
}

#[derive(Serialize)]
struct Start<'a> {
    id: u64,
    command: &'a str,
    /// After this long the agent kills the command's process group and replies with
    /// `timed_out` set.
    timeout_ms: u64,
}

#[derive(Serialize)]
struct Stdin {
    id: u64,
    /// Base64.
    stdin: String,
}

#[derive(Serialize)]
struct StdinEnd {
    id: u64,
    stdin_end: bool,
}

/// One of the guest's replies: exactly one of `stdout`, `stderr` (base64) and `exit`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    id: u64,
    stdout: Option<String>,
    stderr: Option<String>,
    exit: Option<Exit>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Exit {
    code: i32,
    timed_out: bool,
}

impl Guest {
    /// The guest reached through `exec`, the host end of the `exec` channel.
    pub(super) fn new(exec: ChannelEnd) -> Self {
        Self {
            exec: Mutex::new(exec),
        }
    }

    pub async fn exec(&self, command: &str) -> Result<CommandOutput> {
        self.exec_with_input(command, &[], None).await
    }

    /// Runs `command` in the guest with `input` on stdin.
    ///
    /// A non-zero exit status is returned in [`CommandOutput`], not as an error.
    ///
    /// # Errors
    /// - The channel ends, a reply isn't one [`Guest`] describes, or the command outlives
    ///   `duration` (default [`OP_TIMEOUT`]) and the agent kills it.
    pub async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        duration: Option<Duration>,
    ) -> Result<CommandOutput> {
        let duration = duration.unwrap_or(OP_TIMEOUT);

        self.run(command, input, None, duration).await
    }

    /// Runs `command` in the guest with stdin read from the host file `input` and stdout
    /// written to the host file `output`, a chunk at a time, so neither is held whole. Without
    /// `input` stdin is empty; without `output` stdout is captured as with
    /// [`Self::exec_with_input`].
    ///
    /// A non-zero exit status is returned in [`CommandOutput`], not as an error.
    ///
    /// # Errors
    /// - A host file can't be opened, read, created or written, or as for
    ///   [`Self::exec_with_input`].
    pub async fn exec_files(
        &self,
        command: &str,
        input: Option<&Path>,
        output: Option<&Path>,
        duration: Duration,
    ) -> Result<CommandOutput> {
        let stdout = match output {
            Some(path) => Some(
                File::create(path)
                    .await
                    .with_context(|| format!("Create {}", path.display()))?,
            ),
            None => None,
        };
        match input {
            Some(path) => {
                let stdin = File::open(path)
                    .await
                    .with_context(|| format!("Open {}", path.display()))?;
                self.run(command, stdin, stdout, duration).await
            }
            None => {
                self.run(command, tokio::io::empty(), stdout, duration)
                    .await
            }
        }
    }

    /// Sends `command` with `stdin` while reading its replies, writing stdout to `stdout` or,
    /// without it, capturing it.
    async fn run(
        &self,
        command: &str,
        stdin: impl AsyncRead + Unpin,
        stdout: Option<File>,
        duration: Duration,
    ) -> Result<CommandOutput> {
        let mut exec = self.exec.lock().await;
        let id = fastrand::u64(..);
        let start = Start {
            id,
            command,
            timeout_ms: duration.as_millis() as u64,
        };
        let sender = exec.sender();
        let (sent, output) =
            tokio::join!(send(&sender, &start, stdin), receive(&mut exec, id, stdout));
        sent?;
        let (output, timed_out) = output?;
        if timed_out {
            bail!("The command outlived {duration:?}, so the guest agent killed it");
        }

        Ok(output)
    }
}

/// Sends `start`, then `stdin` a chunk at a time, then its end.
///
/// # Errors
/// - Reading `stdin` fails, or the channel ends.
async fn send(
    sender: &ChannelSender,
    start: &Start<'_>,
    mut stdin: impl AsyncRead + Unpin,
) -> Result<()> {
    sender.send(start).await?;
    let mut chunk = vec![0; STDIN_CHUNK];
    loop {
        let read = stdin
            .read(&mut chunk)
            .await
            .context("Read the command's stdin")?;
        if read == 0 {
            break;
        }
        let stdin = STANDARD.encode(&chunk[..read]);
        sender
            .send(&Stdin {
                id: start.id,
                stdin,
            })
            .await?;
    }

    sender
        .send(&StdinEnd {
            id: start.id,
            stdin_end: true,
        })
        .await
}

/// Reads the replies to request `id` until its exit, dropping other requests' replies, and
/// returns the output and whether the command timed out.
///
/// # Errors
/// - The channel ends, a reply isn't one [`Guest`] describes, or writing `stdout` fails.
async fn receive(
    exec: &mut ChannelEnd,
    id: u64,
    mut stdout: Option<File>,
) -> Result<(CommandOutput, bool)> {
    let mut captured = Vec::new();
    let mut stderr = Vec::new();
    loop {
        let reply: Reply = exec.receive().await?;
        if reply.id != id {
            continue;
        }

        match (reply.stdout, reply.stderr, reply.exit) {
            (Some(chunk), None, None) => {
                let chunk = STANDARD
                    .decode(chunk)
                    .context("A reply's stdout isn't base64")?;
                match &mut stdout {
                    Some(file) => file.write_all(&chunk).await?,
                    None => captured.extend(chunk),
                }
            }
            (None, Some(chunk), None) => {
                stderr.extend(
                    STANDARD
                        .decode(chunk)
                        .context("A reply's stderr isn't base64")?,
                );
            }
            (None, None, Some(exit)) => {
                if let Some(file) = &mut stdout {
                    file.flush().await?;
                }
                let output = CommandOutput {
                    stdout: String::from_utf8_lossy(&captured).into_owned(),
                    stderr: String::from_utf8_lossy(&stderr).into_owned(),
                    exit_code: exit.code,
                };

                return Ok((output, exit.timed_out));
            }
            _ => bail!("A reply carries other than one of stdout, stderr and exit"),
        }
    }
}
