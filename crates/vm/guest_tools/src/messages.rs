use rmpv::Value;

use domain::Fault;

/// Output collected from a guest command and its exit code once all output is
/// drained.
#[derive(Debug, PartialEq, Eq)]
pub struct Io {
    pub output: Vec<u8>,
    pub exit: Option<i32>,
}

/// Why the guest program refused a request, such as a missing binary or unknown
/// command ID.
#[derive(Debug, PartialEq, Eq)]
pub struct Refused(pub String);

/// A validated reply or notification from `guest_tools.py`.
pub(crate) enum GuestMessage {
    Started { id: u64 },
    Io { id: u64, io: Io },
    Refused { id: u64, why: String },
    Completed { id: u64 },
}

impl GuestMessage {
    /// Parses a msgpack message sent by `guest_tools.py`, faulting on
    /// unexpected shapes.
    pub(crate) fn parse(message: &Value) -> Result<GuestMessage, Fault> {
        let kind = message["type"].as_str().ok_or_else(unexpected_message)?;
        let id = message["id"].as_u64().ok_or_else(unexpected_message)?;

        match kind {
            "started" => Ok(GuestMessage::Started { id }),
            "io" => {
                let output = message["output"]
                    .as_slice()
                    .ok_or_else(unexpected_message)?
                    .to_vec();
                let exit = match &message["exit"] {
                    Value::Nil => None,
                    Value::Integer(exit) => {
                        let exit = exit.as_i64().ok_or_else(unexpected_message)?;
                        Some(i32::try_from(exit).map_err(|_| unexpected_message())?)
                    }
                    _ => return Err(unexpected_message()),
                };

                Ok(GuestMessage::Io {
                    id,
                    io: Io { output, exit },
                })
            }
            "refused" => {
                let why = message["why"]
                    .as_str()
                    .ok_or_else(unexpected_message)?
                    .to_owned();

                Ok(GuestMessage::Refused { id, why })
            }
            "completed" => Ok(GuestMessage::Completed { id }),
            _ => Err(unexpected_message()),
        }
    }
}

/// Builds a `shell` request message for `guest_tools.py`.
pub(crate) fn shell_request(id: u64, command: &[&str]) -> Value {
    let argv = command
        .iter()
        .map(|&argument| Value::from(argument))
        .collect();

    Value::Map(vec![
        (Value::from("type"), Value::from("shell")),
        (Value::from("id"), Value::from(id)),
        (Value::from("argv"), Value::Array(argv)),
    ])
}

/// Builds an `io` request message for `guest_tools.py`.
pub(crate) fn io_request(id: u64, stdin: &[u8]) -> Value {
    Value::Map(vec![
        (Value::from("type"), Value::from("io")),
        (Value::from("id"), Value::from(id)),
        (Value::from("input"), Value::from(stdin)),
    ])
}

/// The fault of a guest whose program sent a message that isn't a valid guest
/// tools reply.
fn unexpected_message() -> Fault {
    Fault::Guest("guest_tools: A message that isn't the expected one")
}
