//! A guest program's end of a channel to the host, through the guest's channel
//! daemon, `crates/vm/channel/src/channel.py`.

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::Mutex;

use serde::Serialize;
use serde::de::DeserializeOwned;

/// Where the channel daemon listens.
const SOCKET_PATH: &str = "/tmp/haas-channel.sock";

/// One channel's guest end. It talks to the daemon in frames, each a 4-byte
/// big-endian length and that many bytes: first the channel's name, which the
/// daemon acknowledges with one byte, then msgpack messages either way.
pub struct Channel {
    /// Where the host's messages come from. One thread receives.
    reader: UnixStream,
    /// Where messages go, held while one is written so that threads send whole
    /// messages.
    writer: Mutex<UnixStream>,
}

impl Channel {
    /// Opens channel `name`, returning once the daemon has it, so that the
    /// host's messages on it reach it from then on.
    pub fn open(name: &str) -> Channel {
        let mut stream = UnixStream::connect(SOCKET_PATH).expect("The channel daemon listens");
        write_frame(&mut stream, name.as_bytes());
        let mut acknowledgement = [0];
        stream
            .read_exact(&mut acknowledgement)
            .expect("The channel daemon acknowledges a channel");

        Channel {
            reader: stream.try_clone().expect("A socket can be cloned"),
            writer: Mutex::new(stream),
        }
    }

    /// Sends `message` to the host.
    pub fn send(&self, message: &impl Serialize) {
        let message = rmpv::ext::to_value(message).expect("A message serializes to msgpack");
        let mut payload = Vec::new();
        rmpv::encode::write_value(&mut payload, &message).expect("msgpack writes to memory");
        write_frame(&mut self.writer.lock().unwrap(), &payload);
    }

    /// The host's next message, waiting for it.
    pub fn receive<T: DeserializeOwned>(&self) -> T {
        let mut length = [0; 4];
        (&self.reader)
            .read_exact(&mut length)
            .expect("The channel daemon stays up");
        let mut payload = vec![0; u32::from_be_bytes(length) as usize];
        (&self.reader)
            .read_exact(&mut payload)
            .expect("The channel daemon sends whole frames");
        let message =
            rmpv::decode::read_value(&mut payload.as_slice()).expect("The host sends msgpack");

        rmpv::ext::from_value(message).expect("The host sends the channel's messages")
    }
}

fn write_frame(stream: &mut UnixStream, payload: &[u8]) {
    let length = u32::try_from(payload.len()).expect("A message fits in a frame");
    stream
        .write_all(&length.to_be_bytes())
        .and_then(|()| stream.write_all(payload))
        .expect("The channel daemon stays up");
}
