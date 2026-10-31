//! Channels between participants on any hosts, addressed by participant, not host. It orders
//! messages by sequence number, sends them again after a reconnect, and refuses a sender whose
//! lease is stale. It keeps each message until told to release it, and knows nothing else of
//! checkpoints.
//!
//! Note: Safe without the database because every failure rolls back both ends of a channel
//! together, so only the messages in transit at a checkpoint need keeping.

/// How far a participant had read its channels at a local checkpoint.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Positions(pub(crate) u64);

/// One participant's channels.
pub(crate) trait Transport {
    /// Holds back what the participant sends, until `release`.
    async fn hold_back(&self);

    async fn positions(&self) -> Positions;

    /// Sends what was held, and releases what the recovery line shows read.
    async fn release(&self);

    /// Starts from the recovery line's read positions.
    async fn start_from(&self, positions: &Positions);

    /// Sends the kept messages again.
    async fn resend(&self);
}
