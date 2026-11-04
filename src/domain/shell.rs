use async_trait::async_trait;
use base64::{Engine, prelude::BASE64_STANDARD};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

use crate::domain::GuestFault;

const READY: &str = "haas-shell-ready";

const MAX_LINE: usize = 2047;

const WRITE_PIECE: usize = 768;

#[async_trait]
pub(super) trait GuestShell: Send {
    async fn run(&mut self, command: &GuestCommand) -> Result<CommandOutput, GuestFault>;

    async fn read(&mut self, path: &str) -> Result<Vec<u8>, GuestFault> {
        let read = GuestCommand::new(&["base64", path]);
        let encoded = self.run(&read).await?.succeeded(&read)?.output;

        BASE64_STANDARD
            .decode(encoded.replace('\n', ""))
            .map_err(|error| GuestFault::Protocol {
                channel: "shell".into(),
                detail: format!("A read of {path} that isn't base64: {error}"),
            })
    }

    async fn write(&mut self, path: &str, contents: &[u8]) -> Result<(), GuestFault> {
        let create = GuestCommand::new(&[
            "sh",
            "-c",
            r#"mkdir -p "$(dirname "$0")" && : > "$0""#,
            path,
        ]);
        self.run(&create).await?.succeeded(&create)?;
        for piece in contents.chunks(WRITE_PIECE) {
            let append = GuestCommand::new(&["sh", "-c", r#"cat >> "$0""#, path]).stdin(piece);
            self.run(&append).await?.succeeded(&append)?;
        }

        Ok(())
    }
}

pub(super) struct ConsoleShell {
    console: UnixStream,
    next_id: u64,
}

pub(crate) struct GuestCommand {
    argv: Vec<String>,
    stdin: Option<Vec<u8>>,
}

pub(super) struct CommandOutput {
    pub(super) output: String,
    pub(super) exit_code: i32,
}

impl ConsoleShell {
    pub(super) async fn start(console: UnixStream) -> Result<ConsoleShell, GuestFault> {
        let mut shell = ConsoleShell::attach(console);
        shell
            .read_until(|seen| seen.contains(READY).then_some(()))
            .await?;

        Ok(shell)
    }

    pub(super) fn attach(console: UnixStream) -> ConsoleShell {
        ConsoleShell {
            console,
            next_id: 0,
        }
    }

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

#[async_trait]
impl GuestShell for ConsoleShell {
    async fn run(&mut self, command: &GuestCommand) -> Result<CommandOutput, GuestFault> {
        let id = self.next_id;
        self.next_id += 1;
        let line = format!(
            "printf 'haas-%s-start\\n' {id}; {}; printf '\\nhaas-%s-end %s\\n' {id} \"$?\"\n",
            command.line()
        );
        assert!(
            line.len() <= MAX_LINE,
            "A command fits on one line of the console"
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
}

fn console_closed() -> GuestFault {
    GuestFault::Exited {
        status: "its console closed".into(),
    }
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

    pub(crate) fn stdin(mut self, stdin: &[u8]) -> GuestCommand {
        self.stdin = Some(stdin.to_vec());

        self
    }

    fn line(&self) -> String {
        let argv = self
            .argv
            .iter()
            .map(|arg| format!("'{}'", arg.replace('\'', r"'\''")))
            .collect::<Vec<_>>()
            .join(" ");
        match &self.stdin {
            Some(stdin) => format!(
                "printf %s '{}' | base64 -d | {argv}",
                BASE64_STANDARD.encode(stdin)
            ),
            None => argv,
        }
    }
}

impl CommandOutput {
    pub(super) fn succeeded(self, command: &GuestCommand) -> Result<CommandOutput, GuestFault> {
        if self.exit_code != 0 {
            return Err(GuestFault::Command {
                line: command.line(),
                output: self.output,
            });
        }

        Ok(self)
    }
}
