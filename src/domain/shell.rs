//! Running the domain's own commands in the guest on its console, with each argument escaped.

use std::time::{SystemTime, UNIX_EPOCH};

use base64::{Engine, prelude::BASE64_STANDARD};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

use crate::domain::GuestFault;

/// What the guest's shell prints when it starts.
const READY: &str = "haas-shell-ready";

/// The line that ends a command's stdin. Base64 never holds a `-`.
const STDIN_END: &str = "haas-stdin-end";

/// Base64 characters per line of a command's stdin, so a line and the shell's `> ` prompt fit in
/// the console's 80 columns.
const STDIN_LINE: usize = 76;

/// The most stdin a command takes. It's written before the output is read, so the guest's echo of
/// it has to fit in the console's buffers.
const MAX_STDIN: usize = 32 * 1024;

/// Running the domain's own commands in the guest, like `date` and installing guest tools, on its
/// console.
///
/// Note: The image puts a root shell on the console, and one command runs at a time. Only
/// `domain` reaches it. The rest of the crate runs commands through guest tools.
pub(crate) struct GuestShell {
    /// Our end of a socket pair the VM process got as the console's fd.
    console: UnixStream,
    next_id: u64,
}

impl GuestShell {
    /// Waits for the shell to start.
    pub(super) async fn start(console: UnixStream) -> Result<GuestShell, GuestFault> {
        let mut shell = GuestShell::attach(console);
        shell
            .read_until(|seen| seen.contains(READY).then_some(()))
            .await?;

        Ok(shell)
    }

    /// A shell that's already running, as a restored guest's is.
    pub(super) fn attach(console: UnixStream) -> GuestShell {
        GuestShell {
            console,
            next_id: 0,
        }
    }

    /// Runs `command`, and reads its output up to an end marker that carries the exit status.
    /// Each marker is printed with `printf`, so the shell echoing the line back never looks like
    /// one.
    pub(super) async fn run(
        &mut self,
        command: &GuestCommand,
    ) -> Result<CommandOutput, GuestFault> {
        let id = self.next_id;
        self.next_id += 1;
        let line = format!(
            "printf 'haas-%s-start\\n' {id}; {}; printf '\\nhaas-%s-end %s\\n' {id} \"$?\"\n{}",
            command.line(),
            command.here_document()
        );
        self.console
            .write_all(line.as_bytes())
            .await
            .map_err(|_| console_closed())?;

        let start = format!("haas-{id}-start\n");
        let end = format!("\nhaas-{id}-end ");
        let (output, status) = self
            .read_until(|seen| {
                let (_, after) = seen.split_once(&start)?;
                let (output, rest) = after.split_once(&end)?;
                let (status, _) = rest.split_once('\n')?;
                Some((output.to_owned(), status.to_owned()))
            })
            .await?;
        let exit_code = status.parse().map_err(|_| GuestFault::Protocol {
            channel: "console".into(),
            detail: format!("An exit status of {status:?}"),
        })?;

        Ok(CommandOutput { output, exit_code })
    }

    /// Runs `command`, and fails unless it exits 0.
    pub(crate) async fn run_checked(&mut self, command: &GuestCommand) -> Result<(), GuestFault> {
        let ran = self.run(command).await?;
        if ran.exit_code != 0 {
            return Err(GuestFault::Command {
                line: command.line(),
                output: ran.output,
            });
        }

        Ok(())
    }

    /// Sets the guest's clock to `at`.
    pub(super) async fn set_clock(&mut self, at: SystemTime) -> Result<(), GuestFault> {
        let seconds = at
            .duration_since(UNIX_EPOCH)
            .expect("The session clock is after 1970")
            .as_secs();
        let date = GuestCommand::new(&["date", "-s", &format!("@{seconds}")]);

        self.run_checked(&date).await
    }

    /// Reads the console until `found` finds what it's looking for in everything read, with the
    /// terminal's `\r\n` as `\n`.
    async fn read_until<T>(&mut self, found: impl Fn(&str) -> Option<T>) -> Result<T, GuestFault> {
        let mut seen = Vec::new();
        loop {
            let mut chunk = [0; 4096];
            let read = self
                .console
                .read(&mut chunk)
                .await
                .map_err(|_| console_closed())?;
            if read == 0 {
                return Err(console_closed());
            }
            seen.extend_from_slice(&chunk[..read]);

            if let Some(found) = found(&String::from_utf8_lossy(&seen).replace("\r\n", "\n")) {
                return Ok(found);
            }
        }
    }
}

/// The console closed, which means the VM's process exited.
fn console_closed() -> GuestFault {
    GuestFault::Exited {
        status: "its console closed".into(),
    }
}

/// A program and its arguments, and its stdin, for the guest's shell.
pub(crate) struct GuestCommand {
    argv: Vec<String>,
    stdin: Option<Vec<u8>>,
}

impl GuestCommand {
    pub(crate) fn new(argv: &[&str]) -> GuestCommand {
        assert!(
            argv.iter().all(|arg| !arg.contains(char::is_control)),
            "A command for the console has no control characters"
        );

        GuestCommand {
            argv: argv.iter().map(|arg| arg.to_string()).collect(),
            stdin: None,
        }
    }

    /// The command, reading `stdin`.
    pub(crate) fn stdin(mut self, stdin: &[u8]) -> GuestCommand {
        assert!(
            stdin.len() <= MAX_STDIN,
            "A command's stdin is at most {MAX_STDIN} bytes"
        );
        self.stdin = Some(stdin.to_vec());

        self
    }

    /// The command as one shell line: each argument in single quotes, with each `'` as `'\''`.
    /// Its stdin, if it has one, is decoded from the here-document after the line.
    fn line(&self) -> String {
        let argv = self
            .argv
            .iter()
            .map(|arg| format!("'{}'", arg.replace('\'', r"'\''")))
            .collect::<Vec<_>>()
            .join(" ");
        match self.stdin {
            Some(_) => format!("base64 -d <<'{STDIN_END}' | {argv}"),
            None => argv,
        }
    }

    /// The lines after the command's: its stdin as base64, since the console cuts long lines,
    /// then `STDIN_END`. Nothing without stdin.
    fn here_document(&self) -> String {
        let Some(stdin) = &self.stdin else {
            return String::new();
        };
        let encoded = BASE64_STANDARD.encode(stdin);
        let mut lines = String::new();
        for line in encoded.as_bytes().chunks(STDIN_LINE) {
            lines.push_str(str::from_utf8(line).expect("Base64 is ASCII"));
            lines.push('\n');
        }
        lines.push_str(STDIN_END);
        lines.push('\n');

        lines
    }
}

/// What a command printed, and how it exited. The console carries stdout and stderr together.
pub(super) struct CommandOutput {
    pub(super) output: String,
    pub(super) exit_code: i32,
}
