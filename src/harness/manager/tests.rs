use std::{collections::HashSet, sync::Arc};

use reqwest::Client;
use serde_json::{Value, json};

use super::{Harnesses, drive, read_stored, standard::Upstream};
use crate::{
    database::{
        Append, Consistency, Database, DeviceConfig, EntryType, EventId, Keyed, ModelCaller,
        NewThread, Signal, ThreadId, ThreadMetadata, postgres::ScratchDatabase,
    },
    harness::{
        Assets, Event, HarnessType, TurnOutcome,
        codex::{CodexHarness, stand_in_workspace::StandInWorkspace},
        contract::{LogEntry, LogRow, Request, Response},
    },
    timing::TREE_LEASE,
    tools::{CommandTime, OperationRequest, WorkspaceRequest, WorkspaceTool},
};

#[tokio::test]
#[ignore = "requires KVM, Postgres and src/harness/image/build.py"]
async fn real_codex_tree_dropped_mid_command_is_rebuilt_from_the_log_and_finishes_its_turn() {
    let scratch = ScratchDatabase::create(None).await;
    let database = Database::open(&scratch.url()).await.unwrap();
    let Keyed::Created(workspace) = database
        .create_workspace(
            None,
            None,
            &DeviceConfig::default(),
            None,
            Consistency::default(),
            None,
        )
        .await
        .unwrap()
    else {
        unreachable!("a new key creates a workspace");
    };
    let root = NewThread {
        parent_thread_id: None,
        workspace_id: workspace,
        harness: HarnessType::Codex,
        system_prompt: None,
        available_tools: json!([]),
        metadata: ThreadMetadata {
            // A model Codex knows.
            model: "gpt-5.5".to_owned(),
            name: None,
            agent: None,
            reasoning_effort: None,
            depth: 0,
            model_calls: ModelCaller::Client,
        },
    };
    let Some(Keyed::Created(thread)) = database.create_thread(&root, None).await.unwrap() else {
        unreachable!("the workspace is alive");
    };
    let message = json!({"type": "user_message", "text": "Run echo hi."});
    database
        .append_response(thread, None, &message)
        .await
        .unwrap();
    let stand_in = StandInWorkspace::start().await;
    let harnesses = Harnesses {
        assets: Assets::built(),
        codex: CodexHarness { login: None },
        upstream: Upstream {
            url: "http://127.0.0.1:9".to_owned(),
            key: None,
        },
    };
    let client = Client::new();

    // The tree runs until its command's first read waits on the workspace, and is dropped there.
    let lease = database
        .claim_tree("first", TREE_LEASE)
        .await
        .unwrap()
        .unwrap();
    let (read, operation) = tokio::select! {
        driven = drive(&harnesses.codex, &lease, &database, &harnesses, &client) => {
            panic!("the tree went idle before its command ran: {driven:?}")
        }
        read = answer_requests(&database, thread, &stand_in, true) => read.unwrap(),
    };
    let result = stand_in.answer(&operation).await;
    let answer = serde_json::to_value(Response::Workspace {
        result,
        command_time: CommandTime {
            step_ms: 0,
            total_ms: 0,
        },
    })
    .unwrap();
    let appended = database
        .append_response(thread, Some(read), &answer)
        .await
        .unwrap();
    assert!(matches!(appended, Append::Appended(_)), "{appended:?}");
    lease.release().await.unwrap();

    // Claimed again for the read's answer, the tree is rebuilt from the log and finishes.
    let lease = database
        .claim_tree("second", TREE_LEASE)
        .await
        .unwrap()
        .unwrap();
    tokio::select! {
        driven = drive(&harnesses.codex, &lease, &database, &harnesses, &client) => driven.unwrap(),
        _ = answer_requests(&database, thread, &stand_in, false) => unreachable!(),
    }

    let rows: Vec<LogRow> = read_stored(&database, thread, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .filter_map(LogRow::from_stored)
        .collect();
    let starts = rows
        .iter()
        .filter(|row| {
            matches!(&row.entry, LogEntry::Request { request: Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Operation(operation), ..
            }), .. } if operation.body["method"] == "process/start")
        })
        .count();
    assert_eq!(starts, 1, "the command ran once");
    let outputs: Vec<&String> = rows
        .iter()
        .filter_map(|row| match &row.entry {
            LogEntry::Log {
                event: Some(Event::ToolFinished { output, .. }),
                ..
            } => Some(output),
            _ => None,
        })
        .collect();
    assert_eq!(outputs.len(), 1, "{outputs:?}");
    assert!(
        outputs[0].contains("Process exited with code 0") && outputs[0].ends_with("Output:\nhi\n"),
        "{}",
        outputs[0]
    );
    let finished: Vec<&Event> = rows
        .iter()
        .filter_map(|row| match &row.entry {
            LogEntry::Log {
                event: Some(event @ Event::TurnFinished { .. }),
                ..
            } => Some(event),
            _ => None,
        })
        .collect();
    assert_eq!(
        finished,
        [&Event::TurnFinished {
            outcome: TurnOutcome::Completed,
        }]
    );
    assert!(
        database
            .claim_tree("third", TREE_LEASE)
            .await
            .unwrap()
            .is_none(),
        "the frozen tree has no work"
    );
}

/// Answers `thread`'s requests from its log as they come, as the client and the workspace
/// would: the model runs `echo hi`, then says it's done, and `stand_in` answers the workspace's.
/// With `stop_at_read`, the first read of a process is returned unanswered instead.
async fn answer_requests(
    database: &Database,
    thread: ThreadId,
    stand_in: &Arc<StandInWorkspace>,
    stop_at_read: bool,
) -> Option<(EventId, OperationRequest)> {
    let mut changes = database.subscribe();
    let mut answered = HashSet::new();
    loop {
        let rows = read_stored(database, thread, EventId(0)).await.unwrap();
        let responded: HashSet<EventId> = rows.iter().filter_map(|row| row.responds_to).collect();
        for row in rows {
            if row.entry_type != EntryType::Request
                || responded.contains(&row.event_id)
                || !answered.insert(row.event_id)
            {
                continue;
            }
            let (request, _) = Request::from_stored(row.data).unwrap();
            let answer = match request {
                Request::Model { body } => model_answer(&body),
                Request::Workspace(WorkspaceRequest {
                    tool: WorkspaceTool::Operation(operation),
                    ..
                }) => {
                    if stop_at_read && operation.body["method"] == "process/read" {
                        return Some((row.event_id, operation));
                    }
                    let (database, stand_in, request) =
                        (database.clone(), stand_in.clone(), row.event_id);
                    tokio::spawn(async move {
                        let result = stand_in.answer(&operation).await;
                        let answer = Response::Workspace {
                            result,
                            command_time: CommandTime {
                                step_ms: 0,
                                total_ms: 0,
                            },
                        };
                        let answer = serde_json::to_value(answer).unwrap();
                        // A dropped tree's request may be answered after a later one moved on.
                        let _ = database
                            .append_response(thread, Some(request), &answer)
                            .await;
                    });
                    continue;
                }
                other => panic!("Codex asked for {other:?}"),
            };
            let answer = serde_json::to_value(answer).unwrap();
            database
                .append_response(thread, Some(row.event_id), &answer)
                .await
                .unwrap();
        }
        changes
            .changed(|signal| matches!(signal, Signal::Thread { .. }), None)
            .await
            .unwrap();
    }
}

/// The model's answer to a call whose request is `body`: `echo hi` until it saw a command's
/// output, then "Done.".
fn model_answer(body: &Value) -> Response {
    let last_input = body["input"].as_array().unwrap().last().unwrap();
    let item = match last_input["type"] == "function_call_output" {
        true => json!({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "Done."}],
        }),
        false => json!({
            "type": "function_call",
            "call_id": "call",
            "name": "exec_command",
            "arguments": json!({"cmd": "echo hi"}).to_string(),
        }),
    };
    Response::Model {
        events: vec![
            json!({"type": "response.output_item.done", "item": item}),
            json!({"type": "response.completed", "response": {"id": "response"}}),
        ],
    }
}
