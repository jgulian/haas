use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};

use chrono::Utc;
use serde_json::{Value, json};
use tokio::time::timeout;

use super::{LoggedRollout, UnansweredCall, rebuild, truncated_like_codex};
use crate::{
    database::EventId,
    file_store::{FileStore, LocalFileStore},
    harness::{
        Assets, ContentKind, Event, TurnOutcome,
        codex::{
            app_server::CodexMessage, host_workspace::exec_server_on_host, rollout::RolloutLine,
        },
        contract::{LogEntry, LogRow, Request, Response},
        relay::model,
    },
    tools::{
        AfterExit, CommandResult, CommandTime, ShellRequest, WorkspaceRequest, WorkspaceResult,
        WorkspaceTool,
    },
};

/// A turn Codex 0.163 recorded: the model runs `echo hi`, then answers "Done.".
const TURN: &str = include_str!("../../../../tests/fixtures/codex_rollout.jsonl");

#[tokio::test]
#[ignore = "requires src/harness/image/build.py"]
async fn a_turn_rebuilt_after_its_commands_result_goes_on_with_that_result_without_rerunning_it() {
    let scratch = tempfile::tempdir().unwrap();
    let file_store: Arc<dyn FileStore> =
        Arc::new(LocalFileStore::open(scratch.path().join("file-store")).unwrap());
    let (exec_server_url, workspace, mut workspace_requests) =
        exec_server_on_host(file_store.clone()).await;
    let mut model = model::start().await.unwrap();
    // The log as it stood once the workspace answered `echo hi`: Codex had logged the model's
    // call, but not yet the command's output.
    let mut rows: Vec<LogRow> = TURN
        .lines()
        .take(11)
        .enumerate()
        .map(|(index, line)| LogRow {
            id: EventId(index as i64 + 1),
            entry: LogEntry::Log {
                event: None,
                native: Some(serde_json::from_str(line).unwrap()),
            },
        })
        .collect();
    let command = ShellRequest {
        argv: vec!["/bin/bash".into(), "-lc".into(), "echo hi".into()],
        workdir: "/workspace".to_owned(),
        stdin: None,
        tty: false,
        yield_time_ms: None,
        timeout_ms: None,
        after_exit: AfterExit::KillGroup,
    };
    rows.push(LogRow {
        id: EventId(12),
        entry: LogEntry::Request {
            request: Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Shell(command),
                checkpoint: false,
            }),
            native: json!({"thread": "01a15021-2738-7423-abbd-d87428787dbe", "call_id": "call_1"}),
        },
    });
    rows.push(LogRow {
        id: EventId(13),
        entry: LogEntry::Response {
            response: Response::Workspace {
                result: WorkspaceResult::Command(CommandResult {
                    output: "hi\n".to_owned(),
                    exit_code: Some(0),
                    session_id: None,
                    timed_out: false,
                    wall_time_ms: 12,
                }),
                command_time: CommandTime {
                    step_ms: 12,
                    total_ms: 12,
                },
            },
            responds_to: Some(EventId(12)),
        },
    });

    let rebuilt_at = Utc::now().timestamp_millis();
    let (mut codex, mut rollouts) = rebuild(
        &Assets::built().codex,
        &scratch.path().join("codex-home"),
        &exec_server_url,
        &workspace,
        &*file_store,
        model.url(),
        &[&rows],
    )
    .await
    .unwrap();

    let output = "Chunk ID: 00000d\nWall time: 0.0120 seconds\nProcess exited with code 0\n\
                  Original token count: 1\nOutput:\nhi\n";
    let mut model_was_given = None;
    loop {
        tokio::select! {
            call = model.next_call() => {
                let call = call.unwrap();
                model_was_given = call.request["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|item| item["call_id"] == "call_1" && item["type"] == "function_call_output")
                    .map(|item| item["output"].clone());
                call.answer(vec![
                    json!({
                        "type": "response.output_item.done",
                        "item": {
                            "type": "message",
                            "role": "assistant",
                            "content": [{"type": "output_text", "text": "Done."}],
                        },
                    }),
                    json!({"type": "response.completed", "response": {"id": "response"}}),
                ]);
            }
            message = codex.next_message() => {
                if matches!(message.unwrap(), CodexMessage::Notification(notification) if notification.method == "turn/completed") {
                    break;
                }
            }
        }
    }

    assert_eq!(model_was_given, Some(Value::from(output)));
    // Written by HaaS, then by Codex as the turn went on.
    let mut lines = Vec::new();
    while !lines
        .iter()
        .any(|line: &RolloutLine| matches!(line.event, Some(Event::TurnFinished { .. })))
    {
        let written = timeout(Duration::from_secs(10), rollouts.next())
            .await
            .expect("the turn's lines are watched")
            .unwrap();
        lines.extend(written.lines);
    }
    assert!(
        (rebuilt_at..=Utc::now().timestamp_millis()).contains(&lines[0].harness_time),
        "the appended output is stamped when it was appended"
    );
    let events: Vec<Event> = lines
        .into_iter()
        .filter_map(|line| line.event)
        .map(|event| match event {
            // Codex names each message with a fresh ID.
            Event::Content {
                part_id,
                kind,
                text,
                ..
            } => Event::Content {
                message_id: String::new(),
                part_id,
                kind,
                text,
            },
            other => other,
        })
        .collect();
    assert_eq!(
        events,
        [
            Event::ToolFinished {
                call_id: "call_1".to_owned(),
                output: output.to_owned(),
                is_error: false,
            },
            Event::Content {
                message_id: String::new(),
                part_id: "0".to_owned(),
                kind: ContentKind::Text,
                text: "Done.".to_owned(),
            },
            Event::TurnFinished {
                outcome: TurnOutcome::Completed,
            },
        ]
    );
    let mut commands = Vec::new();
    while let Ok(request) = workspace_requests.try_recv() {
        if matches!(&request.workspace.tool, WorkspaceTool::Shell(shell) if shell.argv[0] == "env")
        {
            commands.push(request);
        }
    }
    assert_eq!(commands, []);
}

#[test]
fn a_long_command_output_is_truncated_as_codex_truncated_it() {
    // What Codex 0.163 showed the model for `seq 1 <count>`, by count.
    let shown: HashMap<String, String> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/codex_truncated_outputs.json"
    ))
    .unwrap();
    for (count, shown) in shown {
        let printed: String = (1..=count.parse::<u32>().unwrap())
            .map(|number| format!("{number}\n"))
            .collect();
        assert_eq!(truncated_like_codex(&printed), shown, "seq 1 {count}");
    }
}

#[test]
fn a_patch_cut_off_mid_turn_is_told_its_write_failed_partway() {
    let mut lines: Vec<Value> = TURN
        .lines()
        .take(9)
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    lines.push(json!({
        "timestamp": "2026-10-18T17:48:33.000Z",
        "ordinal": 9,
        "type": "response_item",
        "payload": {
            "type": "custom_tool_call",
            "call_id": "call_1",
            "name": "apply_patch",
            "input": "*** Begin Patch\n*** Add File: notes.txt\n+hi\n*** End Patch\n",
        },
    }));
    let rows: Vec<LogRow> = lines
        .into_iter()
        .enumerate()
        .map(|(index, line)| LogRow {
            id: EventId(index as i64 + 1),
            entry: LogEntry::Log {
                event: None,
                native: Some(line),
            },
        })
        .collect();

    let rollout = LoggedRollout::from_log(&rows, Path::new("/sessions"));

    assert_eq!(
        rollout.unanswered,
        [UnansweredCall::ApplyPatch {
            call_id: "call_1".to_owned(),
        }]
    );
}
