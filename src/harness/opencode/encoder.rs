use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::database::EventRecord;

/// A stored native payload; `durable` is set on the events OpenCode projects into its session store.
#[derive(Deserialize)]
struct NativeEvent {
    id: String,
    #[serde(rename = "type")]
    kind: String,
    properties: Value,
    durable: Option<Durable>,
}

#[derive(Deserialize)]
struct Durable {
    #[serde(rename = "aggregateID")]
    aggregate_id: String,
    seq: u64,
    version: u64,
}

/// One event of OpenCode's `/sync/replay` payload.
#[derive(Debug, Serialize)]
pub(super) struct ReplayEvent {
    id: String,
    #[serde(rename = "aggregateID")]
    aggregate_id: String,
    seq: u64,
    /// The versioned durable type, such as `message.updated.1`.
    #[serde(rename = "type")]
    kind: String,
    data: Value,
}

/// Encodes a thread's log as the durable history that rebuilds its OpenCode session.
/// OpenCode only replays a history that is gap-free from sequence 0.
pub(super) fn replay_events(records: &[EventRecord]) -> Result<Vec<ReplayEvent>> {
    let mut events = Vec::new();
    for record in records {
        let Some(native) = &record.native else {
            continue;
        };
        let native = NativeEvent::deserialize(native)
            .with_context(|| format!("Invalid OpenCode event at cursor {}", record.cursor))?;
        let Some(durable) = native.durable else {
            continue;
        };
        ensure!(
            durable.seq == events.len() as u64,
            "OpenCode history has a gap at cursor {}: expected sequence {}, found {}",
            record.cursor,
            events.len(),
            durable.seq
        );

        events.push(ReplayEvent {
            id: native.id,
            aggregate_id: durable.aggregate_id,
            seq: durable.seq,
            kind: format!("{}.{}", native.kind, durable.version),
            data: native.properties,
        });
    }
    ensure!(!events.is_empty(), "Thread has no durable OpenCode history");

    Ok(events)
}

#[cfg(test)]
#[path = "../../../tests/autogen/opencode_replay.rs"]
mod tests;
