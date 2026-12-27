//! `haas-guest-tools start`: starts a long-lived program, such as a server, and
//! returns once it's ready.

use std::io::{self, BufRead, BufReader};
use std::process::{self, Command, Stdio};

use crate::ready;

/// Starts `argv`, without its stdin and stderr, and tells the launch it's
/// [`ready`] once it prints a line that begins with `line_start`. What it
/// prints after that is dropped. Exits once the program ends, or if its first
/// line didn't begin with that, in which case it never told the launch.
pub(crate) fn start(argv: &[&str], line_start: &str) -> ! {
    let (program, arguments) = argv.split_first().expect("A command names its program");
    let mut program = Command::new(program)
        .args(arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("haas starts programs that are there");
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
