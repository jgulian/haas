use rmpv::Value;
use serde::Deserialize;

/// Packet forwarded between `relay.py` and peer [`crate::NetworkRelay`]
/// capabilities.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Packet {
    Open {
        machine: usize,
        id: u64,
        port: u16,
    },
    Data {
        machine: usize,
        id: u64,
        #[serde(default)]
        from_opener: bool,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    Close {
        machine: usize,
        id: u64,
        #[serde(default)]
        from_opener: bool,
    },
}

impl Packet {
    pub(crate) fn machine(&self) -> usize {
        match *self {
            Packet::Open { machine, .. }
            | Packet::Data { machine, .. }
            | Packet::Close { machine, .. } => machine,
        }
    }

    pub(crate) fn set_machine(&mut self, value: usize) {
        match self {
            Packet::Open { machine, .. }
            | Packet::Data { machine, .. }
            | Packet::Close { machine, .. } => *machine = value,
        }
    }

    pub(crate) fn to_value(&self) -> Value {
        match self {
            Packet::Open { machine, id, port } => Value::Map(vec![
                (Value::from("type"), Value::from("open")),
                (Value::from("machine"), Value::from(*machine as u64)),
                (Value::from("id"), Value::from(*id)),
                (Value::from("port"), Value::from(*port)),
            ]),
            Packet::Data {
                machine,
                id,
                from_opener,
                data,
            } => Value::Map(vec![
                (Value::from("type"), Value::from("data")),
                (Value::from("machine"), Value::from(*machine as u64)),
                (Value::from("id"), Value::from(*id)),
                (Value::from("from_opener"), Value::from(*from_opener)),
                (Value::from("data"), Value::Binary(data.clone())),
            ]),
            Packet::Close {
                machine,
                id,
                from_opener,
            } => Value::Map(vec![
                (Value::from("type"), Value::from("close")),
                (Value::from("machine"), Value::from(*machine as u64)),
                (Value::from("id"), Value::from(*id)),
                (Value::from("from_opener"), Value::from(*from_opener)),
            ]),
        }
    }
}
