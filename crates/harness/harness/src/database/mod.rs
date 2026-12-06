//! The tables `harness_schema.sql` makes, and their queries, one to a file.

mod add_send_message_request;
mod create_tables;
mod send_message_listener;
mod session_history;
mod set_agent_history;

pub(crate) use add_send_message_request::add_send_message_request;
pub(crate) use create_tables::create_tables;
pub(crate) use send_message_listener::SendMessageListener;
pub(crate) use session_history::session_history;
pub(crate) use set_agent_history::set_agent_history;

/// The channel notified with a session's ID each time a request is added for its agent.
const SEND_MESSAGE_REQUEST_CHANNEL: &str = "send_message_request";
