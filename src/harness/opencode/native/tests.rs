use serde_json::json;

use super::*;

fn event(seq: u64, kind: &str, data: Value) -> Value {
    json!({ "id": format!("evt_{seq}"), "aggregate_id": "ses_1", "seq": seq, "type": kind, "data": data })
}

fn message(seq: u64, id: &str, role: &str, time: Value, extra: Value) -> Value {
    let mut info = json!({ "id": id, "role": role, "time": time });
    info.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    event(
        seq,
        "message.updated.1",
        json!({ "sessionID": "ses_1", "info": info }),
    )
}

fn part(seq: u64, part: Value) -> Value {
    event(
        seq,
        "message.part.updated.1",
        json!({ "sessionID": "ses_1", "part": part, "time": 1 }),
    )
}

fn tool(seq: u64, call_id: &str, state: Value) -> Value {
    part(
        seq,
        json!({ "id": format!("prt_{call_id}"), "messageID": "msg_a", "sessionID": "ses_1",
                "type": "tool", "tool": "echo", "callID": call_id, "state": state }),
    )
}

#[test]
fn durable_events_project_to_harness_events() {
    let mut view = View::default();
    let user = message(0, "msg_u", "user", json!({ "created": 1 }), json!({}));
    assert_eq!(
        view.apply(&user),
        [Event::MessageStarted {
            message_id: "msg_u".into(),
            role: Role::User
        }]
    );
    let created = message(1, "msg_a", "assistant", json!({ "created": 2 }), json!({}));
    assert!(matches!(
        view.apply(&created)[..],
        [Event::MessageStarted {
            role: Role::Assistant,
            ..
        }]
    ));
    let text = part(
        2,
        json!({ "id": "prt_t", "messageID": "msg_a", "type": "text", "text": "Hi" }),
    );
    assert_eq!(
        view.apply(&text),
        [Event::ContentUpdated {
            message_id: "msg_a".into(),
            part_id: "prt_t".into(),
            kind: ContentKind::Text,
            text: "Hi".into()
        }]
    );
    let step = part(
        3,
        json!({ "id": "prt_s", "messageID": "msg_a", "type": "step-start" }),
    );
    assert!(
        matches!(&view.apply(&step)[..], [Event::StepStarted { step_id, .. }] if step_id == "msg_a")
    );
    let finish = part(
        4,
        json!({ "id": "prt_f", "messageID": "msg_a", "type": "step-finish", "reason": "stop",
                "tokens": { "input": 3, "output": 2, "reasoning": 1, "cache": { "read": 0, "write": 0 } } }),
    );
    assert_eq!(
        view.apply(&finish),
        [Event::StepFinished {
            message_id: "msg_a".into(),
            step_id: "msg_a".into(),
            reason: Some("stop".into()),
            usage: Some(TokenUsage {
                input: 3,
                output: 2,
                reasoning: Some(1),
                cache_read: Some(0),
                cache_write: Some(0)
            })
        }]
    );
    let completed = message(
        5,
        "msg_a",
        "assistant",
        json!({ "created": 2, "completed": 3 }),
        json!({ "finish": "stop" }),
    );
    assert_eq!(
        view.apply(&completed),
        [Event::MessageFinished {
            message_id: "msg_a".into(),
            reason: Some("stop".into())
        }]
    );
    // A later snapshot of a finished message is not a second finish.
    assert_eq!(view.apply(&completed), []);
    assert_eq!(view.apply(&event(6, "session.updated.1", json!({}))), []);
    assert_eq!(view.outcome(), TurnOutcome::Completed);
}

#[test]
fn only_running_deferred_calls_wait_for_haas() {
    let mut view = View::default();
    let running = json!({ "status": "running", "input": {}, "time": { "start": 1 } });
    let deferred = json!({ "status": "running", "input": {}, "time": { "start": 1 },
                           "metadata": { "haas_deferred": {} } });
    view.apply(&tool(0, "b", deferred.clone()));
    view.apply(&tool(1, "a", deferred));
    view.apply(&tool(2, "c", running));
    assert_eq!(view.deferred(), ["b", "a"]);

    view.apply(&tool(3, "b", json!({ "status": "completed", "input": {}, "output": "x",
                                      "title": "", "metadata": {}, "time": { "start": 1, "end": 2 } })));
    assert_eq!(view.deferred(), ["a"]);
    assert_eq!(view.tool("b").unwrap()["state"]["output"], "x");
}

#[test]
fn tool_parts_project_their_start_and_output_once() {
    let mut view = View::default();
    let input = json!({ "text": "hi" });
    let pending = json!({ "status": "pending", "input": {}, "raw": "" });
    assert_eq!(view.apply(&tool(0, "a", pending)), []);
    let running = json!({ "status": "running", "input": input, "time": { "start": 1 } });
    let started = Event::ToolStarted {
        call_id: "a".into(),
        tool: "echo".into(),
        arguments: input.clone(),
    };
    assert_eq!(view.apply(&tool(1, "a", running.clone())), [started]);
    assert_eq!(view.apply(&tool(2, "a", running)), []);
    let completed = json!({ "status": "completed", "input": input, "output": "hi",
                            "title": "", "metadata": {}, "time": { "start": 1, "end": 2 } });
    let finished = Event::ToolFinished {
        call_id: "a".into(),
        output: "hi".into(),
        is_error: false,
    };
    assert_eq!(view.apply(&tool(3, "a", completed.clone())), [finished]);
    assert_eq!(view.apply(&tool(4, "a", completed)), []);

    // A call first seen already failed projects both at once.
    let failed = json!({ "status": "error", "input": {}, "error": "Tool execution aborted",
                         "time": { "start": 1, "end": 2 } });
    assert_eq!(
        view.apply(&tool(5, "b", failed)),
        [
            Event::ToolStarted {
                call_id: "b".into(),
                tool: "echo".into(),
                arguments: json!({}),
            },
            Event::ToolFinished {
                call_id: "b".into(),
                output: "Tool execution aborted".into(),
                is_error: true,
            },
        ]
    );
}

#[test]
fn the_last_assistant_error_decides_the_outcome() {
    let mut view = View::default();
    let aborted =
        json!({ "error": { "name": "MessageAbortedError", "data": { "message": "Aborted" } } });
    view.apply(&message(
        0,
        "msg_a",
        "assistant",
        json!({ "created": 1 }),
        aborted,
    ));
    assert_eq!(view.outcome(), TurnOutcome::Interrupted { reason: None });

    let failed = json!({ "error": { "name": "APIError", "data": { "message": "Overloaded" } } });
    view.apply(&message(
        1,
        "msg_b",
        "assistant",
        json!({ "created": 1 }),
        failed,
    ));
    assert_eq!(
        view.outcome(),
        TurnOutcome::Failed {
            message: "Overloaded".into()
        }
    );
}

#[test]
fn a_held_step_starts_at_its_new_incomplete_assistant_message() {
    let mut view = View::default();
    view.apply(&message(
        0,
        "msg_old",
        "assistant",
        json!({ "created": 1 }),
        json!({}),
    ));
    let events = [
        message(1, "msg_u", "user", json!({ "created": 2 }), json!({})),
        // Still incomplete, but logged in an earlier flush.
        message(
            2,
            "msg_old",
            "assistant",
            json!({ "created": 1 }),
            json!({}),
        ),
        message(
            3,
            "msg_new",
            "assistant",
            json!({ "created": 3 }),
            json!({}),
        ),
        event(4, "session.updated.1", json!({})),
    ];
    assert_eq!(view.step_start(&events), 2);

    // A step that finished within the batch holds nothing back.
    let finished = message(
        5,
        "msg_new",
        "assistant",
        json!({ "created": 3, "completed": 4 }),
        json!({}),
    );
    let events = [events[0].clone(), events[2].clone(), finished];
    assert_eq!(view.step_start(&events), 3);
}

#[test]
fn durable_types_lose_only_a_numeric_version() {
    assert_eq!(
        event_type(&json!({ "type": "message.part.updated.1" })),
        "message.part.updated"
    );
    assert_eq!(
        event_type(&json!({ "type": "session.idle" })),
        "session.idle"
    );
}
