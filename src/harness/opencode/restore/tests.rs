use serde_json::json;

use super::*;
use crate::{
    database::EventId,
    harness::{
        TurnOutcome,
        contract::{Request, ToolResult},
        test_support::{answer, request_row},
    },
    tools::{ToolCall, WorkspaceRequest, WorkspaceTool},
};

fn row(id: i64, entry: LogEntry) -> LogRow {
    LogRow {
        id: EventId(id),
        entry,
    }
}

fn native_row(id: i64, native: Native) -> LogRow {
    row(
        id,
        LogEntry::Log {
            event: None,
            native: Some(native.into_value()),
        },
    )
}

fn event_row(id: i64, seq: u64) -> LogRow {
    let event = json!({ "id": format!("evt_{seq}"), "aggregate_id": "ses_1", "seq": seq,
                        "type": "session.updated.1", "data": {} });
    native_row(id, Native::Event(event))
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

fn tool_request(id: i64, call_id: &str) -> LogRow {
    let call = ToolCall {
        name: "echo".into(),
        arguments: json!({}),
    };
    request_row(id, json!(call_id), Request::Client(call))
}

#[test]
fn reading_the_log_pairs_requests_with_their_calls() {
    let history = [
        event_row(1, 0),
        event_row(2, 1),
        turn_row(3, Event::TurnStarted),
        native_row(
            4,
            Native::Call {
                call_id: "c1".into(),
                tool: "echo".into(),
                arguments: json!({}),
                context: Value::Null,
            },
        ),
        tool_request(5, "c1"),
        native_row(
            6,
            Native::Call {
                call_id: "c2".into(),
                tool: "echo".into(),
                arguments: json!({}),
                context: Value::Null,
            },
        ),
        tool_request(7, "c2"),
        row(
            8,
            answer(
                EventId(5),
                Response::Client(ToolResult::Output("done".into())),
            ),
        ),
    ];
    let restored = Restored::read(&history).unwrap();
    assert_eq!(restored.events.len(), 2);
    assert!(restored.in_turn);
    // c1 has its result; only c2 is still open.
    assert_eq!(restored.requested, HashSet::from(["c2".into()]));
    let open: Vec<_> = restored
        .requests
        .iter()
        .map(|(id, (_, native))| (*id, native.clone()))
        .collect();
    assert_eq!(open, [(EventId(7), json!("c2"))]);
}

#[test]
fn a_finished_turn_abandons_its_requests_but_not_metadata() {
    let history = [
        request_row(
            1,
            Value::Null,
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Metadata,
                checkpoint: false,
            }),
        ),
        turn_row(2, Event::TurnStarted),
        native_row(
            3,
            Native::Call {
                call_id: "c1".into(),
                tool: "echo".into(),
                arguments: json!({}),
                context: Value::Null,
            },
        ),
        tool_request(4, "c1"),
        turn_row(
            5,
            Event::TurnFinished {
                outcome: TurnOutcome::Interrupted { reason: None },
            },
        ),
        native_row(
            6,
            Native::Queue {
                messages: vec!["next".into()],
            },
        ),
    ];
    let restored = Restored::read(&history).unwrap();
    assert!(!restored.in_turn);
    assert_eq!(restored.queued, ["next"]);
    assert!(restored.requested.is_empty());
    let open: Vec<_> = restored
        .requests
        .iter()
        .map(|(id, (_, native))| (*id, native.clone()))
        .collect();
    assert_eq!(open, [(EventId(1), Value::Null)]);
}

#[test]
fn a_broken_log_cannot_be_read() {
    // A sequence gap: OpenCode only replays a history that is complete from sequence 0.
    assert!(Restored::read(&[event_row(1, 0), event_row(2, 2)]).is_err());
}

#[test]
fn empty_batch_and_rollback_rows_leave_no_trace_in_the_rebuilt_session() {
    let empty = || LogEntry::Log {
        event: None,
        native: None,
    };
    let history = [
        event_row(1, 0),
        row(2, empty()),
        native_row(
            3,
            Native::Call {
                call_id: "c1".into(),
                tool: "echo".into(),
                arguments: json!({}),
                context: Value::Null,
            },
        ),
        row(4, empty()),
        tool_request(5, "c1"),
        row(6, LogEntry::Rollback { from: EventId(9) }),
        event_row(13, 1),
    ];
    let restored = Restored::read(&history).unwrap();
    assert_eq!(restored.events.len(), 2);
    let open: Vec<_> = restored
        .requests
        .iter()
        .map(|(id, (_, native))| (*id, native.clone()))
        .collect();
    assert_eq!(open, [(EventId(5), json!("c1"))]);
}

#[test]
fn replayed_sessions_move_to_the_replaying_servers_directory() {
    let event = json!({
        "id": "e1",
        "aggregate_id": "ses_1",
        "seq": 3,
        "type": "session.updated",
        "data": { "info": { "id": "ses_1", "directory": "/tmp/gone/work" } },
    });
    let message = json!({ "aggregate_id": "ses_1", "data": { "part": { "text": "hi" } } });

    let replayed = replay_event(&event, Path::new("/tmp/now/work"));
    assert_eq!(replayed["aggregateID"], "ses_1");
    assert_eq!(replayed["data"]["info"]["directory"], "/tmp/now/work");
    assert_eq!(
        replay_event(&message, Path::new("/tmp/now/work"))["data"],
        message["data"]
    );
}
