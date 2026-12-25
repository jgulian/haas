//! `haas-guest-tools start --ready-line <start> <program> [<argument>...]` and
//! `haas-guest-tools start --channel <name> <program> [<argument>...]` start a
//! long-lived program, as [`start`] says, in a session of its own. They return
//! once it's ready.

mod start;

use std::env;
use std::io::{self, Read, Write};
use std::process::{self, Command, Stdio};

use crate::start::Ready;

/// The argument [`launch`] starts this program again with, before its own.
const DETACHED: &str = "detached";

fn main() {
    let arguments: Vec<String> = env::args().skip(1).collect();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let [DETACHED, task @ ..] = arguments.as_slice() else {
        launch(&arguments);
    };

    rustix::process::setsid().expect("A started program doesn't lead a process group");
    match task {
        ["start", "--ready-line", line_start, argv @ ..] => {
            start::start(argv, &Ready::Line(line_start))
        }
        ["start", "--channel", channel_name, argv @ ..] => {
            start::start(argv, &Ready::Channel(channel_name))
        }
        _ => panic!("haas starts haas-guest-tools with arguments it takes: {task:?}"),
    }
}

/// Starts this program again in a session of its own with `arguments`, after
/// [`DETACHED`], and exits once that tells it it's [`ready`]: with 0 then, or
/// with 1 if it ended first.
fn launch(arguments: &[&str]) -> ! {
    let mut detached = Command::new(env::current_exe().expect("A program knows its own path"))
        .arg(DETACHED)
        .args(arguments)
        .stdout(Stdio::piped())
        .spawn()
        .expect("A program can start itself");
    let mut ready = [0];
    let read = detached
        .stdout
        .take()
        .expect("Its stdout is piped")
        .read(&mut ready);

    process::exit(if matches!(read, Ok(1)) { 0 } else { 1 })
}

/// Tells [`launch`] it's ready, through stdout.
fn ready() {
    io::stdout()
        .write_all(b"\n")
        .and_then(|()| io::stdout().flush())
        .expect("The launch waits to hear it's ready");
}
