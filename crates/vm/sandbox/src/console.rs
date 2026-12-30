use std::fs;
use std::io::{self, PipeReader, PipeWriter};
use std::os::fd::{AsFd, AsRawFd};
use std::process::Command;

use serde::{Deserialize, Serialize};
use tokio::io::{Join, join};
use tokio::net::unix::pipe::{Receiver, Sender};

use super::Sandbox;

/// CRIU identifies the console's external pipes by their procfs names.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Pipes(pub(super) [String; 2]);

/// Only these pipe ends cross the worker boundary. The shell keeps blocking
/// descriptors while the worker uses nonblocking ends with Tokio.
pub(super) struct Console {
    pub(super) input: PipeWriter,
    pub(super) output: PipeReader,
}

impl Console {
    pub(super) fn start(mut command: Command) -> io::Result<(Sandbox, Self)> {
        let (reader, input) = io::pipe()?;
        let (output, writer) = io::pipe()?;
        command
            .stdin(reader)
            .stdout(writer.try_clone()?)
            .stderr(writer);
        Ok((Sandbox::start(command)?, Self { input, output }))
    }

    pub(super) fn pipes(&self) -> io::Result<Pipes> {
        let name = |fd: std::os::fd::BorrowedFd<'_>| {
            fs::read_link(format!("/proc/self/fd/{}", fd.as_raw_fd()))
                .map(|path| path.to_string_lossy().into_owned())
        };
        Ok(Pipes([
            name(self.input.as_fd())?,
            name(self.output.as_fd())?,
        ]))
    }

    pub(super) fn attach(self) -> io::Result<Join<Receiver, Sender>> {
        Ok(join(
            Receiver::from_owned_fd(self.output.into())?,
            Sender::from_owned_fd(self.input.into())?,
        ))
    }
}
