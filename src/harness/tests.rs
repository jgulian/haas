use serde_json::Value;

use super::{
    Metadata,
    contract::{LogEntry, Request},
    test_support::metadata,
};
use crate::tools::{WorkspaceRequest, WorkspaceTool};

fn workspace(tool: WorkspaceTool) -> Request {
    Request::Workspace(WorkspaceRequest {
        tool,
        checkpoint: false,
    })
}

fn tools(entries: &[LogEntry]) -> Vec<&WorkspaceTool> {
    entries
        .iter()
        .map(|entry| match entry {
            LogEntry::Request {
                request: Request::Workspace(request),
                native: Value::Null,
            } => &request.tool,
            other => panic!("expected a workspace request, got {other:?}"),
        })
        .collect()
}

#[test]
fn the_first_turn_asks_for_metadata_and_the_clock_together() {
    let session = Metadata::default();
    assert!(!session.ready());
    assert_eq!(
        tools(&session.turn_requests([])),
        [&WorkspaceTool::Metadata, &WorkspaceTool::Clock]
    );
}

#[test]
fn later_turns_ask_only_for_the_clock() {
    let session = Metadata {
        workspace: Some(metadata()),
        ..Default::default()
    };
    assert_eq!(tools(&session.turn_requests([])), [&WorkspaceTool::Clock]);
    let ready = Metadata {
        turn_time: Some("2026-09-30T12:00:00Z".parse().unwrap()),
        ..session
    };
    assert!(ready.ready());
    assert!(ready.turn_requests([]).is_empty());
}

#[test]
fn pending_turn_requests_are_not_asked_again() {
    let session = Metadata::default();
    let pending = [
        workspace(WorkspaceTool::Clock),
        workspace(WorkspaceTool::Checkpoint),
    ];
    assert_eq!(
        tools(&session.turn_requests(&pending)),
        [&WorkspaceTool::Metadata]
    );
    let both = [
        workspace(WorkspaceTool::Metadata),
        workspace(WorkspaceTool::Clock),
    ];
    assert!(session.turn_requests(&both).is_empty());
}
