use super::*;
use serde_json::json;

/// Appends a native event's rows to `log` as ingest does, then folds them into the decoder.
fn ingest(decoder: &mut Decoder, log: &mut Vec<EventRecord>, native: Value) -> Vec<Event> {
    decoder.catch_up(log);
    let first = log.len();
    let rows = decoder.log_rows(native);
    for row in rows {
        log.push(EventRecord {
            thread_id: "thread".into(),
            cursor: log.len() as u64 + 1,
            event: row.event,
            native: row.native,
        });
    }
    decoder.catch_up(log);
    log[first..]
        .iter()
        .filter_map(|record| record.event.clone())
        .collect()
}

fn status(kind: &str) -> Value {
    json!({"type":"session.status","properties":{"sessionID":"a","status":{"type":kind}}})
}

fn message(id: &str, role: &str) -> Value {
    json!({"type":"message.updated","properties":{"info":{"sessionID":"a","id":id,"role":role,"time":{}}}})
}

fn user_started(id: &str) -> Vec<Event> {
    vec![
        Event::TurnStarted,
        Event::MessageStarted {
            message_id: id.into(),
            role: Role::User,
        },
    ]
}

#[test]
fn benchmark_message_parts_decode_without_tool_events() -> Result<()> {
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benchmark/usage_data/created");
    let mut content = 0;
    let mut steps = 0;
    for filename in [
        "part_one_interactive.json",
        "part_one_non_interactive.json",
        "part_two.json",
        "part_three.json",
    ] {
        let recording: Value = serde_json::from_slice(&std::fs::read(root.join(filename))?)?;
        let mut decoder = Decoder::default();
        let mut log = Vec::new();
        for message in recording["messages"].as_array().unwrap() {
            ingest(
                &mut decoder,
                &mut log,
                json!({"type":"message.updated","properties":{"info":message["info"]}}),
            );
            for part in message["parts"].as_array().unwrap() {
                let native = json!({"type":"message.part.updated","properties":{"part":part}});
                assert!(decoder.decode(&native).is_ok());
                let events = ingest(&mut decoder, &mut log, native);
                if part["type"] == "tool" {
                    assert!(events.is_empty());
                }
                for event in events {
                    content += usize::from(matches!(event, Event::ContentUpdated { .. }));
                    steps += usize::from(matches!(event, Event::StepFinished { .. }));
                }
            }
        }
    }
    assert!(content > 100);
    assert!(steps > 100);
    Ok(())
}

#[test]
fn errors_do_not_become_successful_turns() -> Result<()> {
    let mut decoder = Decoder::default();
    let mut log = Vec::new();
    assert_eq!(
        ingest(&mut decoder, &mut log, message("msg_1", "user")),
        user_started("msg_1")
    );
    assert!(ingest(&mut decoder, &mut log, status("busy")).is_empty());
    assert!(ingest(&mut decoder, &mut log, status("busy")).is_empty());
    let failed = json!({"type":"session.error","properties":{"sessionID":"a","error":{"data":{"message":"model failed"}}}});
    assert_eq!(
        ingest(&mut decoder, &mut log, failed),
        [Event::TurnFinished {
            outcome: TurnOutcome::Failed {
                message: "model failed".into()
            }
        }]
    );
    assert!(ingest(&mut decoder, &mut log, status("idle")).is_empty());
    assert!(
        ingest(
            &mut decoder,
            &mut log,
            json!({"type":"session.idle","properties":{"sessionID":"a"}})
        )
        .is_empty()
    );
    Ok(())
}

#[test]
fn an_aborted_turn_is_interrupted() -> Result<()> {
    let mut decoder = Decoder::default();
    let mut log = Vec::new();
    ingest(&mut decoder, &mut log, message("msg_1", "user"));
    let aborted = json!({"type":"session.error","properties":{"sessionID":"a","error":{"name":"MessageAbortedError","data":{"message":"Aborted"}}}});
    assert_eq!(
        ingest(&mut decoder, &mut log, aborted),
        [Event::TurnFinished {
            outcome: TurnOutcome::Interrupted {
                reason: Some("Aborted".into())
            }
        }]
    );
    assert_eq!(
        serde_json::to_value(TurnOutcome::Interrupted { reason: None })?,
        json!({"type":"interrupted","reason":null})
    );
    Ok(())
}

#[test]
fn busy_status_alone_does_not_start_a_turn() -> Result<()> {
    let mut decoder = Decoder::default();
    let mut log = Vec::new();
    assert!(ingest(&mut decoder, &mut log, status("busy")).is_empty());
    assert!(ingest(&mut decoder, &mut log, status("idle")).is_empty());
    assert_eq!(
        ingest(&mut decoder, &mut log, message("msg_1", "assistant")),
        [Event::MessageStarted {
            message_id: "msg_1".into(),
            role: Role::Assistant
        }]
    );
    Ok(())
}

#[test]
fn a_turn_ends_once_and_its_trailing_idle_does_not_end_the_next() -> Result<()> {
    let mut decoder = Decoder::default();
    let mut log = Vec::new();
    ingest(&mut decoder, &mut log, message("msg_1", "user"));
    assert!(ingest(&mut decoder, &mut log, status("busy")).is_empty());
    assert_eq!(
        ingest(&mut decoder, &mut log, status("idle")),
        [Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }]
    );
    assert_eq!(
        ingest(&mut decoder, &mut log, message("msg_2", "user")),
        user_started("msg_2")
    );
    assert!(
        ingest(
            &mut decoder,
            &mut log,
            json!({"type":"session.idle","properties":{"sessionID":"a"}})
        )
        .is_empty(),
        "The previous turn's trailing idle must not end the next turn"
    );
    assert!(ingest(&mut decoder, &mut log, status("busy")).is_empty());
    assert_eq!(
        ingest(&mut decoder, &mut log, status("idle")),
        [Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }]
    );
    Ok(())
}

#[test]
fn user_messages_during_a_turn_steer_it() -> Result<()> {
    let mut decoder = Decoder::default();
    let mut log = Vec::new();
    ingest(&mut decoder, &mut log, message("msg_1", "user"));
    ingest(&mut decoder, &mut log, status("busy"));
    for native in [message("msg_2", "user"), message("msg_3", "user")] {
        let id = native["properties"]["info"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            ingest(&mut decoder, &mut log, native),
            [Event::MessageStarted {
                message_id: id,
                role: Role::User
            }]
        );
    }
    assert!(
        ingest(&mut decoder, &mut log, message("msg_1", "user")).is_empty(),
        "A known message's update is not a new message"
    );
    assert_eq!(
        ingest(&mut decoder, &mut log, status("idle")),
        [Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }]
    );
    assert!(
        ingest(&mut decoder, &mut log, message("msg_2", "user")).is_empty(),
        "A steering message's later update starts nothing"
    );
    Ok(())
}

#[test]
fn stored_native_payloads_redecode_and_rebuild_state() -> Result<()> {
    let mut live = Decoder::default();
    let mut log = Vec::new();
    for native in [
        message("u", "user"),
        status("busy"),
        json!({"type":"message.updated","properties":{"info":{"sessionID":"a","id":"m","role":"assistant","time":{}}}}),
        json!({"type":"message.part.updated","properties":{"part":{"sessionID":"a","messageID":"m","id":"p","type":"reasoning","text":"before"}}}),
        json!({"type":"future.event","properties":{"sessionID":"a"}}),
    ] {
        ingest(&mut live, &mut log, native);
    }
    let unmapped = log.last().unwrap();
    assert_eq!(unmapped.event, None);
    assert_eq!(unmapped.native.as_ref().unwrap()["type"], "future.event");

    let mut replayed = Decoder::default();
    let mut replay_log = Vec::new();
    for native in log.iter().filter_map(|record| record.native.clone()) {
        ingest(&mut replayed, &mut replay_log, native);
    }
    assert_eq!(replay_log, log);

    let mut restarted = Decoder::default();
    restarted.catch_up(&log);
    assert_eq!(
        restarted.decode(&status("idle"))?,
        [Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }]
    );
    Ok(())
}

#[test]
fn only_durable_part_snapshots_become_content_events() -> Result<()> {
    let mut decoder = Decoder::default();
    let mut log = Vec::new();
    let part = |kind: &str, text: &str| {
        json!({"type":"message.part.updated","properties":{"part":{
            "sessionID":"a","messageID":"m","id":kind,"type":kind,"text":text
        }}})
    };
    let delta = |kind: &str, text: &str| {
        json!({"type":"message.part.delta","properties":{
            "sessionID":"a","messageID":"m","partID":kind,"field":"text","delta":text
        }})
    };
    for (kind, content_kind) in [
        ("text", ContentKind::Text),
        ("reasoning", ContentKind::Reasoning),
    ] {
        let snapshot = |text: &str| Event::ContentUpdated {
            message_id: "m".into(),
            part_id: kind.into(),
            kind: content_kind,
            text: text.into(),
        };
        assert_eq!(
            ingest(&mut decoder, &mut log, part(kind, "")),
            [snapshot("")]
        );

        for chunk in ["Hello", ", world"] {
            assert!(ingest(&mut decoder, &mut log, delta(kind, chunk)).is_empty());
            let stored = log.last().unwrap();
            assert_eq!(stored.event, None);
            assert_eq!(stored.native, Some(delta(kind, chunk)));
        }

        assert_eq!(
            ingest(&mut decoder, &mut log, part(kind, "Hello, world")),
            [snapshot("Hello, world")]
        );
    }
    assert_eq!(
        serde_json::to_value(&ingest(&mut decoder, &mut log, part("text", "final"))[0])?,
        json!({"type":"content_updated","message_id":"m","part_id":"text","kind":"text","text":"final"})
    );
    Ok(())
}

#[test]
fn compaction_notification_does_not_claim_to_replace_context() -> Result<()> {
    let events = Decoder::default()
        .decode(&json!({"type":"session.compacted","properties":{"sessionID":"a"}}))?;
    assert_eq!(events, [Event::Compacted]);
    assert_eq!(
        serde_json::to_value(&events[0])?,
        json!({"type":"compacted"})
    );
    Ok(())
}

#[test]
fn step_finish_uses_started_step_without_part_id() -> Result<()> {
    let mut decoder = Decoder::default();
    let mut log = Vec::new();
    ingest(
        &mut decoder,
        &mut log,
        json!({"type":"message.part.updated","properties":{"part":{
            "type":"step-start","id":"step","messageID":"m","sessionID":"a"
        }}}),
    );
    let finish = json!({"type":"message.part.updated","properties":{"part":{
        "type":"step-finish","messageID":"m","sessionID":"a","reason":"stop"
    }}});
    assert_eq!(
        ingest(&mut decoder, &mut log, finish.clone()),
        [Event::StepFinished {
            message_id: "m".into(),
            step_id: "step".into(),
            reason: Some("stop".into()),
            usage: None,
        }]
    );
    assert!(decoder.decode(&finish).is_err());
    Ok(())
}

#[test]
fn unrecognized_events_and_parts_are_ignored() -> Result<()> {
    let decoder = Decoder::default();
    for event in [
        json!({"type":"session.updated","properties":{"sessionID":"a","info":{}}}),
        json!({"type":"session.status","properties":{"sessionID":"a","status":{"type":"retry"}}}),
        json!({"type":"message.part.updated","properties":{"part":{"type":"tool","sessionID":"a"}}}),
    ] {
        assert!(decoder.decode(&event)?.is_empty());
    }
    Ok(())
}
