//! Pieces that aren't about any one part of the crate.

pub(crate) mod bridge;
pub(crate) mod checkpoint_queue;
pub(crate) mod link;
pub(crate) mod splitter;

/// What the other end of a transport did that the transport's protocol doesn't allow. Whoever
/// runs the transport knows who its other end is, and so whether this is a fault or a bug.
#[derive(Debug)]
pub(crate) struct ProtocolViolation(pub(crate) &'static str);
