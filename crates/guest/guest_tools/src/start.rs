//! `haas-guest-tools start`: starts a long-lived program, such as a server, and
//! returns once it's ready.

use std::io::{self, BufRead, BufReader, Write};
use std::process::{self, Child, Command, Stdio};
use std::thread;

use haas_channel::Channel;

use crate::ready;

/// When a started program is ready, and where what it prints goes.
pub(crate) enum Ready<'a> {
    /// Once it prints a line that begins with this. What it prints after that
    /// is dropped.
    Line(&'a str),
    /// Once this channel is open. The host's messages on it become the
    /// program's input lines, and the lines it prints become messages to the
    /// host.
    Channel(&'a str),
}

/// Starts `argv`, without its stderr, and tells the launch it's [`ready`] once
/// it is, as `ready` says. Exits once nothing more comes of it: the program
/// ended, or its first line didn't begin as `ready` asks, in which case it
/// never told the launch.
pub(crate) fn start(argv: &[&str], ready: &Ready) -> ! {
    match ready {
        Ready::Line(line_start) => start_ready_on_line(argv, line_start),
        Ready::Channel(channel_name) => start_with_lines_on_channel(argv, channel_name),
    }
}

fn start_ready_on_line(argv: &[&str], line_start: &str) -> ! {
    let mut program = spawn(argv, Stdio::null());
    let mut output = BufReader::new(program.stdout.take().expect("Its stdout is piped"));
    let mut line = Vec::new();
    output
        .read_until(b'\n', &mut line)
        .expect("A program's output can be read");
    if !line.starts_with(line_start.as_bytes()) {
        process::exit(1);
    }

    ready();
    io::copy(&mut output, &mut io::sink()).expect("A program's output can be read");
    program.wait().expect("A started program can be waited on");
    process::exit(0)
}

fn start_with_lines_on_channel(argv: &[&str], channel_name: &str) -> ! {
    let channel = Channel::open(channel_name);
    let mut program = spawn(argv, Stdio::piped());
    let output = BufReader::new(program.stdout.take().expect("Its stdout is piped"));
    let mut input = program.stdin.take().expect("Its stdin is piped");
    ready();

    thread::scope(|scope| {
        scope.spawn(|| {
            for line in output.lines() {
                channel.send(&line.expect("A program prints lines of UTF-8"));
            }
            program.wait().expect("A started program can be waited on");
            process::exit(0)
        });
        loop {
            let line: String = channel.receive();
            input
                .write_all(format!("{line}\n").as_bytes())
                .expect("A program reads its input while it prints");
        }
    })
}

/// Starts `argv` with `input` as its stdin and its stdout piped.
fn spawn(argv: &[&str], input: Stdio) -> Child {
    let (program, arguments) = argv.split_first().expect("A command names its program");

    Command::new(program)
        .args(arguments)
        .stdin(input)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("haas starts programs that are there")
}
