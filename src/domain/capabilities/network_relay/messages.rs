use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum GuestMessage {
    Open { id: u64 },
    Data { id: u64, data: String },
    Close { id: u64 },
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum HostMessage<'a> {
    Open { id: u64, port: u16 },
    Data { id: u64, data: &'a str },
    Close { id: u64 },
}
