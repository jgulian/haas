//! `haas-guest-tools`: runs the host's commands as root, answering the host's
//! [`Request`]s on the `guest_tools` channel one at a time, each at once, while
//! the commands run beside it.
//!
//! The host starts it once after boot. It returns once its channel is open, and
//! carries on in a session of its own.
//!
//! `haas-guest-tools start --ready-line <start> <program> [<argument>...]` and
//! `haas-guest-tools start --channel <name> <program> [<argument>...]` start a
//! long-lived program the same way, as [`start`] says.

mod start;

use std::collections::HashMap;
use std::io::{self, PipeReader, Read, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{self, Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::{env, mem, thread};

use haas_channel::Channel;
use haas_guest_tools::{Reply, Request};

use crate::start::Ready;

const CHANNEL_NAME: &str = "guest_tools";

/// The argument [`launch`] starts this program again with, before its own.
const DETACHED: &str = "detached";

/// The most bytes of output one [`Reply::Io`] carries, and the most a command's
/// kept output holds before the command waits to print more.
const OUTPUT_PIECE: usize = 512 * 1024;

fn main() {
    let arguments: Vec<String> = env::args().skip(1).collect();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let [DETACHED, task @ ..] = arguments.as_slice() else {
        launch(&arguments);
    };

    rustix::process::setsid().expect("A started program doesn't lead a process group");
    match task {
        [] => serve(),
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

/// Opens the channel, tells [`launch`] it's [`ready`], and answers the host's
/// requests.
fn serve() -> ! {
    let channel = Arc::new(Channel::open(CHANNEL_NAME));
    ready();

    let mut commands = Commands::default();
    loop {
        let reply = match channel.receive() {
            Request::Shell { id, argv } => commands.shell(&channel, id, &argv),
            Request::Io { id, input } => commands.io(id, input),
        };
        channel.send(&reply);
    }
}

/// The commands the host started, by the ID it gave each, until it takes their
/// exit status.
#[derive(Default)]
struct Commands {
    running: HashMap<u64, Running>,
}

/// A running command: a thread of its own writes the input it's given, and
/// another keeps what it prints.
struct Running {
    input: mpsc::Sender<Vec<u8>>,
    kept: Arc<Kept>,
}

/// What a command printed that the host hasn't taken, kept until the host takes
/// it.
#[derive(Default)]
struct Kept {
    output: Mutex<Output>,
    /// Signalled when the host takes output.
    taken: Condvar,
}

#[derive(Default)]
struct Output {
    printed: Vec<u8>,
    /// Its exit status, once it exited and all it printed is kept.
    exit: Option<i32>,
}

impl Commands {
    /// Starts `argv` as command `id` in a process group of its own, with
    /// stderr and stdout both its output, and tells the host on `channel`
    /// when it completes.
    fn shell(&mut self, channel: &Arc<Channel>, id: u64, argv: &[String]) -> Reply {
        match Running::start(argv, channel, id) {
            Ok(running) => {
                self.running.insert(id, running);

                Reply::Started { id }
            }
            Err(error) => Reply::Refused {
                id,
                why: error.to_string(),
            },
        }
    }

    /// Gives command `id` `input`, and answers with what it printed since the
    /// last io, and its exit status once all of that is handed over. Then it
    /// forgets the command.
    fn io(&mut self, id: u64, input: Vec<u8>) -> Reply {
        let Some(running) = self.running.get(&id) else {
            return Reply::Refused {
                id,
                why: format!("No command {id}"),
            };
        };
        running.write(input);
        let (output, exit) = running.take();
        if exit.is_some() {
            self.running.remove(&id);
        }

        Reply::Io { id, output, exit }
    }
}

impl Running {
    fn start(argv: &[String], channel: &Arc<Channel>, id: u64) -> io::Result<Running> {
        let (program, arguments) = argv.split_first().expect("A command names its program");
        let (output, output_writer) = io::pipe()?;
        let mut child = Command::new(program)
            .args(arguments)
            .stdin(Stdio::piped())
            .stdout(output_writer.try_clone()?)
            .stderr(output_writer)
            .process_group(0)
            .spawn()?;
        let stdin = child.stdin.take().expect("Its stdin is piped");
        let (input, inputs) = mpsc::channel();
        thread::spawn(move || feed(stdin, inputs));
        let kept = Arc::new(Kept::default());
        let (keeping, channel) = (kept.clone(), channel.clone());
        thread::spawn(move || keep(output, child, &keeping, &channel, id));

        Ok(Running { input, kept })
    }

    /// Hands `input` to the thread writing its input, after any it hasn't
    /// taken. Once the command stops reading its input, the rest is dropped.
    fn write(&self, input: Vec<u8>) {
        if !input.is_empty() {
            let _ = self.input.send(input);
        }
    }

    /// What it printed since the last take, up to a piece, and its exit status
    /// once nothing it printed is left.
    fn take(&self) -> (Vec<u8>, Option<i32>) {
        let mut output = self.kept.output.lock().unwrap();
        let piece = output.printed.len().min(OUTPUT_PIECE);
        let rest = output.printed.split_off(piece);
        let taken = mem::replace(&mut output.printed, rest);
        self.kept.taken.notify_all();
        let exit = if output.printed.is_empty() {
            output.exit
        } else {
            None
        };

        (taken, exit)
    }
}

/// Writes each of `inputs` to `stdin` until the command stops reading it.
fn feed(mut stdin: ChildStdin, inputs: mpsc::Receiver<Vec<u8>>) {
    for input in inputs {
        if stdin.write_all(&input).is_err() {
            return;
        }
    }
}

/// Keeps what `child` prints to `output` in `kept`, waiting while a piece is
/// kept, so that a command nobody takes from waits once its pipe is full too.
/// Once it exits, keeps its exit status, a signal's as 128 and the signal, and
/// tells the host on `channel`.
fn keep(mut output: PipeReader, mut child: Child, kept: &Kept, channel: &Channel, id: u64) {
    let mut piece = vec![0; OUTPUT_PIECE];
    loop {
        let read = output
            .read(&mut piece)
            .expect("A command's output can be read");
        if read == 0 {
            break;
        }
        let kept_output = kept.output.lock().unwrap();
        let mut kept_output = kept
            .taken
            .wait_while(kept_output, |kept_output| {
                kept_output.printed.len() >= OUTPUT_PIECE
            })
            .unwrap();
        kept_output.printed.extend_from_slice(&piece[..read]);
    }
    let status = child.wait().expect("A started command can be waited on");
    let exit = status.code().unwrap_or_else(|| {
        128 + status
            .signal()
            .expect("A command exits or a signal ends it")
    });
    kept.output.lock().unwrap().exit = Some(exit);
    channel.send(&Reply::Completed { id });
}
