use super::*;
use crate::harness::Event;
use serde_json::json;

fn log(natives: Vec<Value>) -> Vec<EventRecord> {
    natives
        .into_iter()
        .enumerate()
        .map(|(index, native)| EventRecord {
            thread_id: "thread".into(),
            cursor: index as u64 + 1,
            event: None,
            native: Some(native),
        })
        .collect()
}

fn durable(id: &str, kind: &str, seq: u64) -> Value {
    json!({
        "id": id,
        "type": kind,
        "properties": {"sessionID": "ses_a"},
        "durable": {"aggregateID": "ses_a", "seq": seq, "version": 1},
    })
}

#[test]
fn durable_events_encode_in_log_order_with_versioned_types() -> Result<()> {
    let mut records = log(vec![
        durable("evt_1", "session.created", 0),
        json!({"id": "evt_2", "type": "session.status", "properties": {"sessionID": "ses_a"}}),
        durable("evt_3", "message.updated", 1),
    ]);
    records.push(EventRecord {
        thread_id: "thread".into(),
        cursor: 4,
        event: Some(Event::TurnStarted),
        native: None,
    });

    let events = replay_events(&records)?;

    assert_eq!(
        serde_json::to_value(&events)?,
        json!([
            {"id": "evt_1", "aggregateID": "ses_a", "seq": 0, "type": "session.created.1", "data": {"sessionID": "ses_a"}},
            {"id": "evt_3", "aggregateID": "ses_a", "seq": 1, "type": "message.updated.1", "data": {"sessionID": "ses_a"}},
        ])
    );
    Ok(())
}

#[test]
fn a_missing_sequence_is_rejected() {
    let missing_first = log(vec![durable("evt_2", "session.updated", 1)]);
    let error = replay_events(&missing_first).unwrap_err().to_string();
    assert!(error.contains("expected sequence 0, found 1"), "{error}");

    let missing_middle = log(vec![
        durable("evt_1", "session.created", 0),
        durable("evt_3", "message.updated", 2),
    ]);
    let error = replay_events(&missing_middle).unwrap_err().to_string();
    assert!(error.contains("expected sequence 1, found 2"), "{error}");
}

#[test]
fn a_log_without_durable_history_is_rejected() {
    let records = log(vec![
        json!({"id": "evt_1", "type": "session.idle", "properties": {"sessionID": "ses_a"}}),
    ]);
    let error = replay_events(&records).unwrap_err().to_string();
    assert!(error.contains("no durable OpenCode history"), "{error}");
}
