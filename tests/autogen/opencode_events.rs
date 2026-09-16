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
            let id = message["info"]["sessionID"].as_str().unwrap();
            for event in decoder.decode(
                &json!({"type":"message.updated","properties":{"info":message["info"]}}),
                id,
            )? {
                assert_eq!(
                    serde_json::from_value::<Event>(serde_json::to_value(&event)?)?,
                    event
                );
            }
            for part in message["parts"].as_array().unwrap() {
                let events = decoder.decode(
                    &json!({"type":"message.part.updated","properties":{"part":part}}),
                    id,
                )?;
                if part["type"] == "tool" {
                    assert!(events.is_empty());
                }
                for event in events {
                    assert!(!matches!(
                        event,
                        Event::ToolRequested { .. } | Event::ToolFinished { .. }
                    ));
                    content += usize::from(matches!(event, Event::ContentUpdated { .. }));
                    steps += usize::from(matches!(event, Event::StepFinished { .. }));
                    assert_eq!(
                        serde_json::from_value::<Event>(serde_json::to_value(&event)?)?,
                        event
                    );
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
    let mut decoder = Decoder::default();
    let busy =
        json!({"type":"session.status","properties":{"sessionID":"a","status":{"type":"busy"}}});
    assert!(decoder.decode(&busy, "other")?.is_empty());
    assert_eq!(
        decoder.decode(&busy, "a")?,
        [Event::TurnStarted { turn_id: None }]
    );
    assert!(decoder.decode(&busy, "a")?.is_empty());
    let failed = json!({"type":"session.error","properties":{"sessionID":"a","error":{"data":{"message":"model failed"}}}});
    assert_eq!(
        decoder.decode(&failed, "a")?,
        [Event::TurnFinished {
            turn_id: None,
            outcome: TurnOutcome::Failed {
                message: "model failed".into()
            }
        }]
    );
    assert!(
        decoder
            .decode(
                &json!({"type":"session.idle","properties":{"sessionID":"a"}}),
                "a"
            )?
            .is_empty()
    );
    Ok(())
}

#[test]
fn compaction_notification_does_not_claim_to_replace_context() -> Result<()> {
    let mut decoder = Decoder::default();
    let events = decoder.decode(
        &json!({"type":"session.compacted","properties":{"sessionID":"a"}}),
        "a",
    )?;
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
