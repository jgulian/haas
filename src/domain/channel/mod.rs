//! The channels between a domain's host and its guest. Each channel has its own path to the
//! guest, in layers that each know only the one under them:
//!
//! ```text
//! channel    one per capability   the queue pair of values a capability holds
//! bridge     one per channel      adds a checkpoint's marks: `Bridge`
//! splitter   one per channel      cuts a message into packets, and joins them: `splitter`
//! link       one per channel      gives the other end each packet once, in order: `Link`
//! stream     one at a time        the socket the guest connected on for the channel: `Stream`
//! ```
//!
//! `Channels` puts the host's layers together, and `channel.py` the guest's.

mod channels;
mod stream;

pub(super) use self::{channels::Channels, stream::Stream};
