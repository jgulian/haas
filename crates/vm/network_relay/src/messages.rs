//! The relay's messages with `relay.py`. Each has its `type` and the `id` of its connection:
//!
//! ```text
//! {"type": "open", "id": 2}                     the guest opened connection 2
//! {"type": "open", "id": 3, "port": 8000}       the host opens connection 3 to the guest's port
//! {"type": "data", "id": 2, "data": <bytes>}
//! {"type": "close", "id": 2}                    the sender writes no more on connection 2
//! ```

use rmpv::Value;

pub(super) enum GuestMessage {
    Open { id: u64 },
    Data { id: u64, data: Vec<u8> },
    Close { id: u64 },
}

impl GuestMessage {
    /// Reads a message `relay.py` sent, or nothing when it isn't one of them.
    pub(super) fn from_value(message: &Value) -> Option<GuestMessage> {
        let id = message["id"].as_u64()?;

        match message["type"].as_str()? {
            "open" => Some(GuestMessage::Open { id }),
            "data" => {
                let data = message["data"].as_slice()?.to_vec();
                Some(GuestMessage::Data { id, data })
            }
            "close" => Some(GuestMessage::Close { id }),
            _ => None,
        }
    }
}

pub(super) enum HostMessage<'a> {
    Open { id: u64, port: u16 },
    Data { id: u64, data: &'a [u8] },
    Close { id: u64 },
}

impl HostMessage<'_> {
    pub(super) fn to_value(&self) -> Value {
        match *self {
            HostMessage::Open { id, port } => Value::Map(vec![
                (Value::from("type"), Value::from("open")),
                (Value::from("id"), Value::from(id)),
                (Value::from("port"), Value::from(port)),
            ]),
            HostMessage::Data { id, data } => Value::Map(vec![
                (Value::from("type"), Value::from("data")),
                (Value::from("id"), Value::from(id)),
                (Value::from("data"), Value::from(data)),
            ]),
            HostMessage::Close { id } => Value::Map(vec![
                (Value::from("type"), Value::from("close")),
                (Value::from("id"), Value::from(id)),
            ]),
        }
    }
}
