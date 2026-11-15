use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::Fault;

const READY: &str = "haas-shell-ready";

const MAX_LINE: usize = 2047;

#[async_trait]
pub trait GuestShell: Send {
    async fn run(&mut self, command: &GuestCommand) -> Result<CommandOutput, Fault>;
}

pub struct ConsoleShell<Console> {
    console: Console,
    next_id: u64,
}

pub struct GuestCommand {
    argv: Vec<String>,
}

pub struct CommandOutput {
    pub output: String,
    pub exit_code: i32,
}

impl<Console: AsyncRead + AsyncWrite + Send + Unpin> ConsoleShell<Console> {
    pub async fn start(console: Console) -> Result<ConsoleShell<Console>, Fault> {
        let mut shell = ConsoleShell::attach(console);
        shell
            .read_until(|seen| seen.contains(READY).then_some(()))
            .await?;

        Ok(shell)
    }

    pub fn attach(console: Console) -> ConsoleShell<Console> {
        ConsoleShell {
            console,
            next_id: 0,
        }
    }

    async fn read_until<T>(&mut self, found: impl Fn(&str) -> Option<T>) -> Result<T, Fault> {
        let mut seen = Vec::new();
        loop {
            let mut chunk = [0; 4096];
            let read = self
                .console
                .read(&mut chunk)
                .await
                .map_err(|_| Fault::Guest("Exited: its console closed"))?;
            if read == 0 {
                return Err(Fault::Guest("Exited: its console closed"));
            }
            seen.extend_from_slice(&chunk[..read]);

            if let Some(found) = found(&String::from_utf8_lossy(&seen).replace("\r\n", "\n")) {
                return Ok(found);
            }
        }
    }
}

#[async_trait]
impl<Console: AsyncRead + AsyncWrite + Send + Unpin> GuestShell for ConsoleShell<Console> {
    async fn run(&mut self, command: &GuestCommand) -> Result<CommandOutput, Fault> {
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
            .map_err(|_| Fault::Guest("Exited: its console closed"))?;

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
        let exit_code = status
            .parse()
            .map_err(|_| Fault::Guest("console: An exit status that isn't a number"))?;

        Ok(CommandOutput { output, exit_code })
    }
}

impl GuestCommand {
    pub fn new(argv: &[&str]) -> GuestCommand {
        assert!(
            argv.iter().all(|arg| !arg.contains(char::is_control)),
            "A command for the console has no control characters"
        );

        GuestCommand {
            argv: argv.iter().map(|arg| arg.to_string()).collect(),
        }
    }

    fn line(&self) -> String {
        self.argv
            .iter()
            .map(|arg| format!("'{}'", arg.replace('\'', r"'\''")))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

impl CommandOutput {
    pub fn succeeded(self) -> Result<CommandOutput, Fault> {
        if self.exit_code != 0 {
            return Err(Fault::Guest("shell: A command failed"));
        }

        Ok(self)
    }
}
