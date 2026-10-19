use serde_json::json;

use super::CodexHarness;
use crate::{
    database::{ModelCaller, ThreadId, ThreadMetadata, ThreadRecord, WorkspaceId},
    harness::{
        Assets, HarnessType,
        codex::{CodexToolCall, stand_in_workspace::StandInWorkspace},
        contract::{Harness, Next, Request, Response, ThreadLog, Tree},
        firecracker::{HARNESS, MicroVm},
    },
    tools::{CommandTime, WorkspaceRequest, WorkspaceTool},
};

#[tokio::test]
#[ignore = "requires KVM and src/harness/image/build.py"]
async fn real_codex_in_a_tree_runs_its_exec_command_in_the_workspace() {
    let workspace = StandInWorkspace::start().await;
    let root = ThreadId(1);
    let record = ThreadRecord {
        id: root,
        parent_thread_id: None,
        workspace_id: WorkspaceId(1),
        harness: HarnessType::Codex,
        alive: true,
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
    let vm = MicroVm::boot(&Assets::built(), HARNESS).await.unwrap();
    let mut tree = CodexHarness { login: None }
        .open(
            vm,
            vec![ThreadLog {
                record,
                rows: Vec::new(),
            }],
        )
        .await
        .unwrap();
    tree.deliver(
        root,
        Response::UserMessage {
            text: "Run echo hi.".to_owned(),
            idempotency_key: None,
        },
    )
    .await
    .unwrap();

    let mut starts = Vec::new();
    let mut command_output = None;
    loop {
        let call = match tree.next().await.unwrap() {
            Next::Logs { thread, .. } => {
                assert_eq!(thread, root);
                continue;
            }
            Next::Call(call) => call,
            Next::Child(child) => panic!("Codex started a child: {child:?}"),
            Next::Idle => break,
        };
        assert_eq!(call.request.thread, root);
        match call.request.request.clone() {
            Request::Model { body } => {
                let last_input = body["input"].as_array().unwrap().last().unwrap();
                let item = if last_input["type"] == "function_call_output" {
                    command_output = Some(last_input["output"].as_str().unwrap().to_owned());
                    json!({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "Done."}],
                    })
                } else {
                    json!({
                        "type": "function_call",
                        "call_id": "call",
                        "name": "exec_command",
                        "arguments": json!({"cmd": "echo hi"}).to_string(),
                    })
                };
                call.answer(Response::Model {
                    events: vec![
                        json!({"type": "response.output_item.done", "item": item}),
                        json!({"type": "response.completed", "response": {"id": "response"}}),
                    ],
                });
            }
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Operation(operation),
                ..
            }) => {
                if operation.body["method"] == "process/start" {
                    starts.push((
                        call.request.native.clone(),
                        operation.body["params"]["argv"].clone(),
                    ));
                }
                let workspace = workspace.clone();
                tokio::spawn(async move {
                    let result = workspace.answer(&operation).await;
                    call.answer(Response::Workspace {
                        result,
                        command_time: CommandTime {
                            step_ms: 0,
                            total_ms: 0,
                        },
                    });
                });
            }
            other => panic!("Codex asked for {other:?}"),
        }
    }

    let call = CodexToolCall {
        thread: starts
            .first()
            .and_then(|(native, _)| native["thread"].as_str())
            .unwrap_or_default()
            .to_owned(),
        call_id: "call".to_owned(),
    };
    assert_eq!(
        starts,
        [(
            serde_json::to_value(call).unwrap(),
            json!(["/bin/bash", "-lc", "echo hi"]),
        )]
    );
    let command_output = command_output.unwrap();
    assert!(
        command_output.contains("Process exited with code 0")
            && command_output.ends_with("Output:\nhi\n"),
        "{command_output}"
    );
    tree.freeze().await.unwrap();
}
