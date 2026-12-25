//! The tables `harness_schema.sql` makes, and their queries, one to a file.

mod add_history_entries;
mod add_send_message_request;
mod commit_history_entries;
mod connect;
mod create_tables;
mod history_entry;
mod send_message_listener;
mod session_history;
mod set_history_end;

pub(crate) use add_history_entries::add_history_entries;
pub(crate) use add_send_message_request::add_send_message_request;
pub(crate) use commit_history_entries::commit_history_entries;
pub use connect::connect;
pub(crate) use create_tables::create_tables;
pub(crate) use history_entry::HistoryEntry;
pub(crate) use send_message_listener::SendMessageListener;
pub use send_message_listener::SendMessageRequest;
pub(crate) use session_history::session_history;
use set_history_end::set_history_end;

/// The channel notified with a session's ID each time a request is added for
/// its agent.
const SEND_MESSAGE_REQUEST_CHANNEL: &str = "send_message_request";
