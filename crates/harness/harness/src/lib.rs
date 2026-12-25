//! What a capability that runs a session's agent uses to run it: the session's
//! user messages ([`UserMessageReader`]), when its VM is on ([`Turns`]), and
//! its history in the database ([`History`]). It also has the API's routes for
//! talking to the agent ([`router`]).

mod database;
mod history;
mod router;
mod turns;
mod user_message;
mod user_message_reader;

pub use self::database::{SendMessageRequest, connect};
pub use self::history::History;
pub use self::router::router;
pub use self::turns::{TurnEffect, TurnEvent, Turns};
pub use self::user_message::UserMessage;
pub use self::user_message_reader::UserMessageReader;

/// The directory in the workspace VM that an agent works in. It's empty, or
/// holds the session's workspace archive.
pub const WORKSPACE: &str = "/workspace";
