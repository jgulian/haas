use serde_json::json;

use super::*;
use crate::{
    database::EventId,
    harness::{
        TurnOutcome,
        test_support::{answer, call_result, request_row},
    },
    tools::ToolCall,
};

fn row(id: i64, entry: LogEntry) -> LogRow {
    LogRow {
        id: EventId(id),
        entry,
    }
}

fn native_row(id: i64, native: Native) -> LogRow {
    row(id, native.into_log(None))
}

fn turn_row(id: i64, event: Event) -> LogRow {
    row(
        id,
        LogEntry::Log {
            event: Some(event),
            native: None,
        },
    )
}

fn message(role: &str, text: &str) -> Value {
    json!({ "type": "message", "role": role, "content": [{ "type": "input_text", "text": text }] })
}

fn model_row(id: i64, input: Vec<Value>) -> LogRow {
    let body = json!({ "input": input });
    request_row(id, Value::Null, Request::Model { body })
}

fn result_row(id: i64, request: i64, result: Response) -> LogRow {
    row(id, answer(EventId(request), result))
}

fn tool_rows(id: i64, call_id: &str) -> [LogRow; 2] {
    [
        native_row(
            id,
            Native::Call {
                call_id: call_id.into(),
                tool: "echo".into(),
                arguments: json!("{}"),
                context: Value::Null,
                at: 1_000,
            },
        ),
        request_row(
            id + 1,
            json!(call_id),
            Request::Client(ToolCall {
                name: "echo".into(),
                arguments: json!({}),
            }),
        ),
    ]
}

/// The first step of a turn: Codex's two initial-context items, then the user's message.
fn first_step() -> Vec<LogRow> {
    vec![
        turn_row(1, Event::TurnStarted),
        native_row(2, Native::Model { initial_context: 2 }),
        model_row(
            3,
            vec![
                message("developer", "instructions"),
                message("user", "<environment_context>"),
                message("user", "hi"),
            ],
        ),
        result_row(
            4,
            3,
            call_result(
                "r1",
                &[
                    ("c1", "echo", json!({ "text": "1" })),
                    ("c2", "echo", json!({})),
                ],
            ),
        ),
    ]
}

#[tokio::test]
async fn the_log_rebuilds_history_without_initial_context() {
    let mut history = first_step();
    history.extend(tool_rows(5, "c1"));
    history.extend(tool_rows(7, "c2"));
    history.push(row(
        9,
        answer(
            EventId(6),
            Response::Client(ToolResult::Error("failed".into())),
        ),
    ));
    let state = State::read(&history, None).await.unwrap();

    let result = call_result(
        "r1",
        &[
            ("c1", "echo", json!({ "text": "1" })),
            ("c2", "echo", json!({})),
        ],
    );
    let Response::Model { events } = result else {
        unreachable!("call_result is a model result");
    };
    let mut expected = vec![message("user", "hi")];
    expected.extend(
        events
            .iter()
            .filter(|event| event["type"] == "response.output_item.done")
            .map(|event| event["item"].clone()),
    );
    assert_eq!(state.history, expected);
    assert!(state.pending.is_none());
    assert!(state.in_turn);
    let calls: Vec<_> = state
        .calls
        .iter()
        .map(|call| {
            (
                call.id.as_str(),
                call.arguments.clone(),
                call.output.clone(),
            )
        })
        .collect();
    assert_eq!(
        calls,
        [
            (
                "c1",
                json!({ "text": "1" }).to_string(),
                Some("failed".into())
            ),
            ("c2", json!({}).to_string(), None),
        ]
    );
    let open: Vec<_> = state
        .requests
        .iter()
        .map(|(id, (_, native))| (*id, native.clone()))
        .collect();
    assert_eq!(open, [(EventId(8), Some(Awaiting::Call("c2".into())))]);
}

#[tokio::test]
async fn an_interrupt_writes_codex_aborted_outputs_and_survives_a_reopen() {
    let mut history = first_step();
    history.extend(tool_rows(5, "c1"));
    history.extend(tool_rows(7, "c2"));
    history.push(row(
        9,
        answer(
            EventId(6),
            Response::Client(ToolResult::Output("done".into())),
        ),
    ));
    let mut state = State::read(&history, None).await.unwrap();
    let items = state.abort(3_400);
    let outputs: Vec<&Value> = items.iter().map(|item| &item["output"]).collect();
    assert_eq!(outputs[..2], ["done", "aborted by user after 2.4s"]);
    assert_eq!(items[2]["content"][0]["text"], TURN_ABORTED);
    assert!(!state.in_turn && state.calls.is_empty() && state.requests.is_empty());

    // The interrupted turn's log rebuilds the same history.
    let finished = Event::TurnFinished {
        outcome: TurnOutcome::Interrupted { reason: None },
    };
    history.push(row(10, Native::Aborted { items }.into_log(Some(finished))));
    let reopened = State::read(&history, None).await.unwrap();
    assert_eq!(reopened.history, state.history);
    assert!(!reopened.in_turn && reopened.requests.is_empty());
}

#[tokio::test]
async fn an_interrupt_during_a_model_call_keeps_its_input() {
    let history = [
        turn_row(1, Event::TurnStarted),
        native_row(2, Native::Model { initial_context: 1 }),
        model_row(
            3,
            vec![
                message("user", "<environment_context>"),
                message("user", "hi"),
            ],
        ),
    ];
    let mut state = State::read(&history, None).await.unwrap();
    let items = state.abort(0);
    assert_eq!(items.len(), 1);
    assert_eq!(state.history, [message("user", "hi"), items[0].clone()]);
    assert!(state.pending.is_none() && state.requests.is_empty());
}

#[tokio::test]
async fn an_unanswered_model_request_is_pending() {
    let history = [
        native_row(1, Native::Model { initial_context: 1 }),
        model_row(
            2,
            vec![
                message("user", "<environment_context>"),
                message("user", "hi"),
            ],
        ),
        native_row(
            3,
            Native::Queue {
                messages: vec!["later".into()],
            },
        ),
    ];
    let state = State::read(&history, None).await.unwrap();
    assert_eq!(state.pending, Some(vec![message("user", "hi")]));
    assert!(state.waiting_on_model());
    assert_eq!(state.queued, ["later"]);
}

#[tokio::test]
async fn empty_batch_and_rollback_rows_leave_no_trace_in_the_rebuilt_session() {
    let empty = |id| {
        row(
            id,
            LogEntry::Log {
                event: None,
                native: None,
            },
        )
    };
    let mut history = first_step();
    history.insert(1, empty(10));
    history.push(empty(11));
    history.push(row(12, LogEntry::Rollback { from: EventId(13) }));
    history.extend(tool_rows(5, "c1"));
    let with_empty = State::read(&history, None).await.unwrap();
    let mut history = first_step();
    history.extend(tool_rows(5, "c1"));
    let without = State::read(&history, None).await.unwrap();
    assert_eq!(with_empty.history, without.history);
    assert_eq!(with_empty.calls.len(), without.calls.len());
    assert_eq!(with_empty.requests, without.requests);
    assert_eq!(with_empty.in_turn, without.in_turn);
}

#[test]
fn elements_are_replaced_wherever_they_appear() {
    assert_eq!(
        replace_element("a <d>x</d> b <d></d> <d>unclosed", "d", "y"),
        "a <d>y</d> b <d>y</d> <d>unclosed"
    );
}
