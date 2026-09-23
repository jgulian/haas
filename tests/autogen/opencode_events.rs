use super::*;
use serde_json::json;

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
        for message in recording["messages"].as_array().unwrap() {
            decoder.thread_id = message["info"]["sessionID"].as_str().unwrap().to_owned();
            decoder
                .decode(&json!({"type":"message.updated","properties":{"info":message["info"]}}))?;
            for part in message["parts"].as_array().unwrap() {
                let events = decoder
                    .decode(&json!({"type":"message.part.updated","properties":{"part":part}}))?;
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
fn errors_do_not_become_successful_turns_and_other_sessions_are_ignored() -> Result<()> {
    let mut decoder = decoder("a");
    let busy =
        json!({"type":"session.status","properties":{"sessionID":"a","status":{"type":"busy"}}});
    assert!(
        decoder
            .decode(&json!({"type":"session.status","properties":{"sessionID":"other","status":{"type":"busy"}}}))?
            .is_empty()
    );
    assert_eq!(decoder.decode(&busy)?, [Event::TurnStarted]);
    assert!(decoder.decode(&busy)?.is_empty());
    let failed = json!({"type":"session.error","properties":{"sessionID":"a","error":{"data":{"message":"model failed"}}}});
    assert_eq!(
        decoder.decode(&failed)?,
        [Event::TurnFinished {
            outcome: TurnOutcome::Failed {
                message: "model failed".into()
            }
        }]
    );
    assert!(
        decoder
            .decode(&json!({"type":"session.idle","properties":{"sessionID":"a"}}))?
            .is_empty()
    );
    Ok(())
}

#[test]
fn compaction_notification_does_not_claim_to_replace_context() -> Result<()> {
    let events =
        decoder("a").decode(&json!({"type":"session.compacted","properties":{"sessionID":"a"}}))?;
    assert_eq!(events, [Event::Compacted]);
    // Previously persisted bare notifications remain readable.
    assert_eq!(
        serde_json::from_value::<Event>(json!({"type":"compacted"}))?,
        events[0]
    );
    assert_eq!(
        serde_json::to_value(&events[0])?,
        json!({"type":"compacted"})
    );
    Ok(())
}

#[test]
fn step_finish_uses_started_step_without_part_id() -> Result<()> {
    let mut decoder = decoder("a");
    decoder.decode(&json!({"type":"message.part.updated","properties":{"part":{
        "type":"step-start","id":"step","messageID":"m","sessionID":"a"
    }}}))?;
    let finish = json!({"type":"message.part.updated","properties":{"part":{
        "type":"step-finish","messageID":"m","sessionID":"a","reason":"stop"
    }}});
    assert_eq!(
        decoder.decode(&finish)?,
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
    let mut decoder = decoder("a");
    for event in [
        json!({"type":"session.updated","properties":{"sessionID":"a","info":{}}}),
        json!({"type":"session.status","properties":{"sessionID":"a","status":{"type":"retry"}}}),
        json!({"type":"message.part.updated","properties":{"part":{"type":"tool","sessionID":"a"}}}),
        json!({"type":"message.part.delta","properties":{
            "sessionID":"a","messageID":"m","partID":"unknown","field":"text","delta":"x"
        }}),
    ] {
        assert!(decoder.decode(&event)?.is_empty());
    }
    Ok(())
}
