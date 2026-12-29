use crate::CapabilityMessage;

/// Who a [`crate::Machine`] runs for. It gets the machine its checkpoints, and
/// carries messages between its capabilities and those of its session's other
/// machines.
pub trait Coordinator: Send {
    /// Asks for a checkpoint of the session, which is frozen once it's taken if
    /// `frozen` is set.
    fn request_checkpoint(&mut self, frozen: bool);

    /// Sends `message` to the machine it's to.
    fn send(&mut self, message: CapabilityMessage);

    /// Waits for the next message to the machine. Dropping it loses none.
    fn receive(&mut self) -> impl Future<Output = CapabilityMessage> + Send;
}
