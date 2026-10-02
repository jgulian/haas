use std::time::Duration;

use serde_json::json;
use tempfile::TempDir;

use super::*;
use crate::{
    database::{Consistency, Keyed, NewThread, ThreadMetadata, WorkspaceId},
    harness::test_support::{metadata, repository_path, text_result},
    tools::{ToolCall, WorkspaceResult},
};

fn stored(
    id: i64,
    entry_type: EntryType,
    responds_to: Option<i64>,
    data: Value,
) -> database::LogRow {
    database::LogRow {
        event_id: EventId(id),
        entry_type,
        target: None,
        responds_to: responds_to.map(EventId),
        data,
    }
}

#[test]
fn harness_entries_commit_with_their_target_and_read_back_unchanged() {
    let entries = [
        LogEntry::Request {
            request: Request::Client(ToolCall {
                name: "lookup".into(),
                arguments: json!({ "id": 1 }),
            }),
            native: json!("call_1"),
        },
        LogEntry::Request {
            request: Request::Model { body: json!({}) },
            native: Value::Null,
        },
        LogEntry::Log {
            event: Some(Event::TurnStarted),
            native: Some(json!({ "kind": "queue" })),
        },
        LogEntry::Log {
            event: None,
            native: None,
        },
    ];
    let targets: Vec<_> = entries
        .iter()
        .map(|entry| match new_entry(entry).unwrap() {
            NewEntry::Request { target, .. } => Some(target),
            _ => None,
        })
        .collect();
    assert_eq!(
        targets,
        [Some(Target::Client), Some(Target::Model), None, None]
    );

    for (id, entry) in entries.into_iter().enumerate() {
        let (entry_type, data) = match new_entry(&entry).unwrap() {
            NewEntry::Request { data, .. } => (EntryType::Request, data),
            NewEntry::Log(data) => (EntryType::Log, data),
        };
        let row = log_row(stored(id as i64 + 1, entry_type, None, data)).unwrap();
        assert_eq!(row.entry, entry);
    }
    assert!(new_entry(&LogEntry::Rollback { from: EventId(1) }).is_err());
}

#[test]
fn responses_and_rollbacks_read_as_the_contract_has_them() {
    let response = log_row(stored(
        4,
        EntryType::Response,
        Some(3),
        json!({ "type": "client", "output": "done" }),
    ))
    .unwrap();
    assert_eq!(
        response.entry,
        LogEntry::Response {
            response: Response::Client(crate::harness::contract::ToolResult::Output("done".into())),
            responds_to: Some(EventId(3)),
        }
    );
    let rollback = log_row(stored(9, EntryType::Rollback, None, json!({ "from": 5 }))).unwrap();
    assert_eq!(rollback.entry, LogEntry::Rollback { from: EventId(5) });
}

#[test]
fn a_request_stays_unanswered_until_its_response() {
    let request = |id| LogRow {
        id: EventId(id),
        entry: LogEntry::Request {
            request: Request::Model { body: json!({}) },
            native: Value::Null,
        },
    };
    let answer = |id, request| LogRow {
        id: EventId(id),
        entry: LogEntry::Response {
            response: Response::Model { events: Vec::new() },
            responds_to: Some(EventId(request)),
        },
    };
    let mut unanswered = HashMap::new();
    track(&mut unanswered, &[request(2), request(3), answer(4, 2)]);
    assert_eq!(unanswered.keys().collect::<Vec<_>>(), [&EventId(3)]);
    track(&mut unanswered, &[answer(5, 3)]);
    assert!(unanswered.is_empty());
}

/// The first unanswered request with `target`, polling until one appears.
async fn requested(database: &Database, thread: ThreadId, target: Target) -> database::LogRow {
    loop {
        let rows = database.read_log(thread, EventId(0), 1000).await.unwrap();
        let open = rows.iter().find(|row| {
            row.target == Some(target)
                && !rows
                    .iter()
                    .any(|other| other.responds_to == Some(row.event_id))
        });
        if let Some(row) = open {
            return row.clone();
        }
        sleep(POLL_INTERVAL).await;
    }
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_runs_a_turn_through_the_database() {
    let directory = TempDir::new().unwrap();
    let url = format!(
        "sqlite:{}?mode=rwc",
        directory.path().join("haas.sqlite").display()
    );
    let database = Database::open(&url).await.unwrap();
    let Keyed::Created(workspace) = database
        .create_workspace(None, Consistency::default(), None)
        .await
        .unwrap()
    else {
        unreachable!("a new key creates a workspace");
    };
    let thread = NewThread {
        parent_thread_id: None,
        workspace_id: workspace,
        harness: HarnessType::OpenCode,
        system_prompt: None,
        available_tools: json!([]),
        metadata: ThreadMetadata {
            model: "gpt-5".into(),
            name: None,
            agent: None,
            reasoning_effort: None,
            forked_through: None,
        },
    };
    let Some(Keyed::Created(thread)) = database.create_thread(&thread, None).await.unwrap() else {
        unreachable!("the workspace is alive");
    };
    database
        .append_response(
            thread,
            None,
            &json!({ "type": "user_message", "text": "Say hi" }),
        )
        .await
        .unwrap();

    let harness = OpenCodeHarness::start(OpenCodeHarnessConfig {
        binary: repository_path(".haas/bin/opencode"),
        plugin: repository_path(".haas/build/thread.js"),
        context_limit: 100_000,
        output_limit: 4_000,
    })
    .await
    .expect("OpenCode starts");
    let lease = database
        .claim_thread("test", THREAD_LEASE)
        .await
        .unwrap()
        .expect("the message makes the thread claimable");
    let driven = {
        let database = database.clone();
        tokio::spawn(async move { drive(&harness, lease, &database).await })
    };

    // The test answers as the workspace service and as the client would.
    answer_metadata(&database, workspace).await;
    let model = requested(&database, thread, Target::Model).await;
    let result = serde_json::to_value(text_result("r1", "Hi.")).unwrap();
    database
        .append_response(thread, Some(model.event_id), &result)
        .await
        .unwrap();

    // The turn ends with nothing unanswered, so the manager releases the thread.
    tokio::time::timeout(Duration::from_secs(120), driven)
        .await
        .expect("the manager finishes the turn")
        .unwrap()
        .unwrap();
    let rows = read_stored(&database, thread, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    assert!(rows.iter().any(|row| matches!(
        row.entry,
        LogEntry::Log {
            event: Some(Event::TurnFinished { .. }),
            ..
        }
    )));
    assert!(
        database
            .claim_thread("test", THREAD_LEASE)
            .await
            .unwrap()
            .is_none(),
        "the released thread has nothing new to claim"
    );
}

/// Claims the workspace and answers its metadata request.
async fn answer_metadata(database: &Database, workspace: WorkspaceId) {
    let lease = loop {
        if let Some(lease) = database
            .claim_workspace("test", THREAD_LEASE)
            .await
            .unwrap()
        {
            break lease;
        }
        sleep(POLL_INTERVAL).await;
    };
    assert_eq!(lease.workspace().id, workspace);
    let event = loop {
        if let Some(event) = lease.next_event().await.unwrap() {
            break event;
        }
        sleep(POLL_INTERVAL).await;
    };
    let answer =
        serde_json::to_value(Response::Workspace(WorkspaceResult::Metadata(metadata()))).unwrap();
    lease.respond(&event, &answer, None, None).await.unwrap();
    lease.release().await.unwrap();
}
