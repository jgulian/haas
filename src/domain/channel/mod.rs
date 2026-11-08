//! The sequence-and-acknowledgement protocol between a domain's host and its guest.
//!
//! Note: Each channel is one stream connection its guest program opens, which sends
//! `{"channel": "<name>"}` first. Then each side sends newline-delimited JSON lines,
//! `{"seq": n, "ack": n, "body": <message>}`. `seq` numbers a side's messages from 1, `ack` is the
//! highest `seq` the sender has taken from the other side, and an ack-only line has no
//! `body`. Each side starts a connection with an ack-only line, the host first, then sends again
//! every message after the other's ack. `channel.py` is the guest's side.

mod channels;
mod checkpointed_spsc;
mod link;
mod router;
mod stream;
pub(super) mod unix;
pub(super) mod vsock;

pub(super) use self::channels::Channels;
pub(crate) use self::checkpointed_spsc::{CheckpointedReceiver, CheckpointedSender, Sent};
