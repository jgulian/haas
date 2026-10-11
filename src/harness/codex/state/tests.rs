use bytes::Bytes;
use serde_json::json;

use super::*;
use crate::{
    database::EventId,
    harness::{
        TurnOutcome,
        test_support::{TestStore, answer, call_result, request_row, workspace_answer},
    },
    tools::ToolCall,
};

/// A 1x1 PNG.
const PNG: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
    0x89, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0xf8, 0xcf, 0xc0, 0xf0,
    0x1f, 0x00, 0x05, 0x00, 0x01, 0xff, 0x89, 0x99, 0x3d, 0x1d, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45,
    0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
];

fn row(id: i64, entry: LogEntry) -> LogRow {
    LogRow {
        id: EventId(id),
        entry,
    }
}

/// The state a log rebuilds, in a test that reads no images.
async fn read(history: &[LogRow]) -> State {
    let store = TestStore::new();
    State::read(history, None, &*store.store).await.unwrap()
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
        native_row(
            2,
            Native::Model {
                initial_context: 2,
                compacted: 0,
            },
        ),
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
    let state = read(&history).await;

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
    let mut state = read(&history).await;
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
    let reopened = read(&history).await;
    assert_eq!(reopened.history, state.history);
    assert!(!reopened.in_turn && reopened.requests.is_empty());
}

#[tokio::test]
async fn an_interrupt_during_a_model_call_keeps_its_input() {
    let history = [
        turn_row(1, Event::TurnStarted),
        native_row(
            2,
            Native::Model {
                initial_context: 1,
                compacted: 0,
            },
        ),
        model_row(
            3,
            vec![
                message("user", "<environment_context>"),
                message("user", "hi"),
            ],
        ),
    ];
    let mut state = read(&history).await;
    let items = state.abort(0);
    assert_eq!(items.len(), 1);
    assert_eq!(state.history, [message("user", "hi"), items[0].clone()]);
    assert!(state.pending.is_none() && state.requests.is_empty());
}

#[tokio::test]
async fn an_unanswered_model_request_is_pending() {
    let history = [
        native_row(
            1,
            Native::Model {
                initial_context: 1,
                compacted: 0,
            },
        ),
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
    let state = read(&history).await;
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
    let with_empty = read(&history).await;
    let mut history = first_step();
    history.extend(tool_rows(5, "c1"));
    let without = read(&history).await;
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

/// A turn whose model called `view_image` on `frame.png`, which the workspace read into the file
/// store as `files/frame`.
fn viewed_image() -> Vec<LogRow> {
    let mut history = first_step();
    history[3] = result_row(
        4,
        3,
        call_result(
            "r1",
            &[("c1", "view_image", json!({ "path": "frame.png" }))],
        ),
    );
    history.push(native_row(
        5,
        Native::Call {
            call_id: "c1".into(),
            tool: "view_image".into(),
            arguments: json!({ "path": "frame.png" }).to_string().into(),
            context: json!({ "path": "/workspace/project/frame.png", "detail": "high" }),
            at: 1_000,
        },
    ));
    history.push(request_row(
        6,
        json!("c1"),
        Request::Workspace(WorkspaceRequest {
            tool: WorkspaceTool::ReadFile {
                path: "/workspace/project/frame.png".into(),
            },
            checkpoint: false,
        }),
    ));
    history.push(result_row(
        7,
        6,
        workspace_answer(WorkspaceResult::File {
            key: "files/frame".into(),
            size: PNG.len() as u64,
        }),
    ));
    history
}

#[tokio::test]
async fn an_open_view_image_call_rereads_its_image_from_the_file_store() {
    let store = TestStore::new();
    store
        .store
        .put_bytes(
            &crate::file_store::ObjectKey::new("files/frame").unwrap(),
            PNG.into(),
        )
        .await
        .unwrap();
    let state = State::read(&viewed_image(), None, &*store.store)
        .await
        .unwrap();

    let stored = Image::store(&*store.store, "image/png".into(), Bytes::from_static(PNG));
    let url = stored.await.unwrap().url;
    assert_eq!(
        state.calls[0].output,
        Some(json!([{ "type": "input_image", "image_url": url, "detail": "high" }]))
    );
    // The log already holds the call's `ToolFinished`.
    assert!(state.ended.is_empty());
}

#[tokio::test]
async fn an_answered_view_image_call_leaves_the_file_store_alone() {
    let mut history = viewed_image();
    history.push(native_row(
        8,
        Native::Model {
            initial_context: 2,
            compacted: 0,
        },
    ));
    history.push(model_row(
        9,
        vec![
            message("developer", "instructions"),
            message("user", "<environment_context>"),
            message("user", "hi"),
        ],
    ));

    // The store is empty: reading the image would fail.
    let state = read(&history).await;
    assert!(state.calls.is_empty());
}

#[tokio::test]
async fn the_log_rebuilds_a_compaction_and_the_history_it_left() {
    let context = [
        message("developer", "instructions"),
        message("user", "<environment_context>"),
    ];
    let compacted = vec![message("user", "hi"), message("user", "summary")];
    let mut history = first_step();
    history.extend(tool_rows(5, "c1"));
    history.extend(tool_rows(7, "c2"));
    for (id, request) in [(9, 6), (10, 8)] {
        history.push(result_row(
            id,
            request,
            Response::Client(ToolResult::Output("done".into())),
        ));
    }
    let state = read(&history).await;
    // The last result counted 15 tokens.
    assert!(state.needs_compaction(Some(15)));
    assert!(!state.needs_compaction(Some(16)));
    assert!(!state.needs_compaction(None));

    history.push(native_row(11, Native::Compact { initial_context: 2 }));
    let mut input = context.to_vec();
    input.push(message("user", "hi"));
    input.push(message("user", "compact"));
    history.push(model_row(12, input));
    let state = read(&history).await;
    assert!(matches!(state.compaction, Some(Compaction::Requested)));
    assert!(state.waiting_on_model());
    assert_eq!(state.history, [message("user", "hi")]);
    assert!(state.pending.is_none() && state.calls.is_empty());

    // Its result leaves the history, and the tokens counted, to the next request.
    history.push(result_row(13, 12, counting_result()));
    let state = read(&history).await;
    assert!(matches!(state.compaction, Some(Compaction::Answered(_))));
    assert_eq!(state.history, [message("user", "hi")]);
    assert!(!state.needs_compaction(Some(16)));

    // The next request holds the compacted history, then Codex's initial context.
    history.push(native_row(
        14,
        Native::Model {
            initial_context: 2,
            compacted: 2,
        },
    ));
    history.push(model_row(
        15,
        [compacted.clone(), context.to_vec()].concat(),
    ));
    let state = read(&history).await;
    assert!(state.compaction.is_none());
    assert_eq!(state.pending, Some(compacted));
}

/// A text result counting a million tokens.
fn counting_result() -> Response {
    let Response::Model { mut events } = crate::harness::test_support::text_result("c", "summary")
    else {
        unreachable!("text_result is a model result");
    };
    events.last_mut().unwrap()["response"]["usage"]["total_tokens"] = json!(1_000_000);
    Response::Model { events }
}
