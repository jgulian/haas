use std::{collections::HashMap, time::Duration};

use chrono::DateTime;
use serde_json::{Value, json};
use tokio::time::timeout;

use super::{Rebuilt, rebuild, truncated_like_codex};
use crate::{
    database::EventId,
    harness::{
        Assets, ContentKind, Event, TurnOutcome,
        codex::{
            app_server::{CodexMessage, ModelProvider},
            exec_server,
            rollout::RolloutLine,
            stand_in_workspace::StandInWorkspace,
            vm::CodexVm,
        },
        contract::{LogEntry, LogRow, Request, Response},
        firecracker::{HARNESS, MicroVm},
        relay::model,
    },
    tools::{CommandTime, OperationRequest, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
};

/// A turn Codex 0.163 recorded: the model runs `echo hi`, then answers "Done.".
const TURN: &str = include_str!("../../../../tests/fixtures/codex_rollout.jsonl");

#[tokio::test]
#[ignore = "requires KVM and src/harness/image/build.py"]
async fn a_turn_rebuilt_after_its_commands_result_goes_on_with_that_result_without_rerunning_it() {
    let workspace = StandInWorkspace::start().await;
    let exec = exec_server::start().await.unwrap();
    let mut model = model::start().await.unwrap();
    let vm = MicroVm::boot(&Assets::built(), HARNESS).await.unwrap();
    let codex_vm = CodexVm::prepare(vm, model.address(), exec.address(), None)
        .await
        .unwrap();
    let mut workspace_requests = workspace.serve(exec);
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
    // Codex started `echo hi` for the model's call, and a read of it saw it exit.
    let operation = |method: &str, params: Value| {
        Request::Workspace(WorkspaceRequest {
            tool: WorkspaceTool::Operation(OperationRequest {
                handler: "codex-exec-server".to_owned(),
                body: json!({"method": method, "params": params}),
            }),
            checkpoint: false,
        })
    };
    let answer = |result: Value| Response::Workspace {
        result: WorkspaceResult::Operation(json!({"result": result})),
        command_time: CommandTime {
            step_ms: 0,
            total_ms: 0,
        },
    };
    let start = json!({
        "processId": "p1",
        "argv": ["/bin/bash", "-lc", "echo hi"],
        "cwd": "file:///workspace",
        "env": {},
        "tty": false,
        "arg0": null,
    });
    let read = json!({"processId": "p1", "afterSeq": 0, "maxBytes": null, "waitMs": 86_400_000});
    let read_answer = json!({
        "chunks": [{"seq": 1, "stream": "stdout", "chunk": "aGkK"}],
        "nextSeq": 4,
        "exited": true,
        "exitCode": 0,
        "closed": true,
        "failure": null,
        "sandboxDenied": false,
    });
    let tool_call = json!({"thread": "01a15021-2738-7423-abbd-d87428787dbe", "call_id": "call_1"});
    for (id, entry) in [
        (
            12,
            LogEntry::Request {
                request: operation("process/start", start),
                native: tool_call,
            },
        ),
        (
            13,
            LogEntry::Response {
                response: answer(json!({"processId": "p1"})),
                responds_to: Some(EventId(12)),
            },
        ),
        (
            14,
            LogEntry::Request {
                request: operation("process/read", read),
                native: Value::Null,
            },
        ),
        (
            15,
            LogEntry::Response {
                response: answer(read_answer),
                responds_to: Some(EventId(14)),
            },
        ),
    ] {
        rows.push(LogRow {
            id: EventId(id),
            entry,
        });
    }

    let now = DateTime::from_timestamp_millis(1_792_400_000_000).unwrap();
    let Rebuilt {
        app_server: mut codex,
        mut rollouts,
        mut mirror,
        resumed,
        ..
    } = rebuild(
        &codex_vm,
        &ModelProvider::Haas {
            url: CodexVm::model_url(),
        },
        &[&rows],
        now,
    )
    .await
    .unwrap();
    resumed.await.unwrap();

    let output = "Chunk ID: 00000f\nWall time: 0.0000 seconds\nProcess exited with code 0\n\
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
            change = mirror.next() => change.unwrap().apply(codex_vm.home()).unwrap(),
        }
    }

    assert_eq!(model_was_given, Some(Value::from(output)));
    // Written by HaaS, then by Codex as the turn went on.
    let mut lines = Vec::new();
    while !lines
        .iter()
        .any(|line: &RolloutLine| matches!(line.event, Some(Event::TurnFinished { .. })))
    {
        tokio::select! {
            written = timeout(Duration::from_secs(10), rollouts.next()) => {
                lines.extend(written.expect("the turn's lines are watched").unwrap().lines);
            }
            change = mirror.next() => change.unwrap().apply(codex_vm.home()).unwrap(),
        }
    }
    assert_eq!(lines[0].harness_time, 1_792_400_000_000);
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
    let mut starts = Vec::new();
    while let Ok(request) = workspace_requests.try_recv() {
        if matches!(&request.workspace.tool, WorkspaceTool::Operation(operation) if operation.body["method"] == "process/start")
        {
            starts.push(request);
        }
    }
    assert_eq!(starts, []);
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
