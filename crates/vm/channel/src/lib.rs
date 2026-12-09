//! The multiplexed transport between a machine's host and its guest, carrying
//! `(channel, value)` messages over one link:
//!
//! ```text
//! channel    one per machine      the queue pair of `(channel_name, Value)` messages
//! splitter   one per machine      cuts a message into packets, and joins them: `splitter`
//! link       one per machine      gives the other end each packet once, in order: `Link`
//! stream     one at a time        the socket the guest connected on: `Stream`
//! ```
//!
//! `Channel` runs the host's layers, and `channel.py` the guest's.

mod channel;

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rmpv::Value;

use domain::shell::{GuestCommand, GuestShell};
use domain::{DomainDrive, DriveError, Fault, PROGRAMS};

pub use self::channel::{Channel, ChannelState};

/// The channel `channel.py` keeps for itself, as its `CLOCK_CHANNEL`, rather
/// than handing to a client: a message on it sets the guest's clock.
const CLOCK_CHANNEL: &str = "clock";

/// The guest's side of the channel: `channel.py`, and what it imports from
/// beside it.
const GUEST_SIDE: [(&str, &str); 3] = [
    ("channel.py", include_str!("channel.py")),
    (
        "link.py",
        include_str!("../../../primitives/link/src/link/link.py"),
    ),
    (
        "splitter.py",
        include_str!("../../../primitives/link/src/splitter/splitter.py"),
    ),
];

/// Puts the guest's channel scripts on `drive` before boot.
pub fn on_prepare(drive: &mut dyn DomainDrive) -> Result<(), Fault> {
    for (name, contents) in GUEST_SIDE {
        let written = drive.write(&Path::new(PROGRAMS).join(name), contents.as_bytes());

        match written {
            Ok(()) => {}
            Err(DriveError::NoSpace) => {
                return Err(Fault::Guest("Archive: It leaves no room for the channels"));
            }
            Err(error) => {
                panic!("Putting the channels on the drive only fails on a full disk: {error:?}")
            }
        }
    }

    Ok(())
}

/// Starts the guest's channel daemon, which [`on_prepare`] put on the drive,
/// and returns once its local socket is listening.
pub async fn on_boot(shell: &mut dyn GuestShell) -> Result<(), Fault> {
    let start = GuestCommand::new(&[
        "sh",
        "-c",
        r#"python3 -B "$0/channel.py" </dev/null >/dev/null 2>&1"#,
        PROGRAMS,
    ]);
    shell.run(&start).await?.succeeded()?;

    Ok(())
}

/// The message that sets the guest's clock to `at` once `channel.py` reads it,
/// which is before it hands on any message sent after this one.
pub fn clock_message(at: SystemTime) -> (String, Value) {
    let nanoseconds = at
        .duration_since(UNIX_EPOCH)
        .expect("The session clock is after 1970")
        .as_nanos();
    let nanoseconds = u64::try_from(nanoseconds).expect("The session clock is before 2554");

    (CLOCK_CHANNEL.to_owned(), Value::from(nanoseconds))
}
