use std::{path::Path, sync::Arc};

use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::mpsc;

use super::{
    app_server::{AppServer, CodexMessage},
    exec_server,
    host_workspace::answer_on_host,
};
use crate::{
    file_store::{FileStore, LocalFileStore},
    harness::{
        Assets,
        contract::{ToolDefinition, ToolResult},
        relay::model::{self, ModelRelay},
    },
    tools::{AfterExit, ShellRequest, ToolCall, WorkspaceRequest, WorkspaceTool},
};

/// Codex on a thread working in `workspace` with its own `tools`, whose model calls the test
/// answers. This machine
/// stands in for the workspace's VM, answering Codex's workspace requests as they come, from the
/// thread's start on, and sending each one it answered. The temporary directory holds Codex's home
/// and the file store.
async fn start_codex(
    workspace: &Path,
    tools: &[ToolDefinition],
) -> (
    TempDir,
    AppServer,
    ModelRelay,
    String,
    mpsc::UnboundedReceiver<WorkspaceRequest>,
) {
    let scratch = tempfile::tempdir().unwrap();
    let file_store: Arc<dyn FileStore> =
        Arc::new(LocalFileStore::open(scratch.path().join("file-store")).unwrap());
    let model = model::start().await.unwrap();
    let mut exec = exec_server::start(file_store.clone()).await.unwrap();
    let url = exec.url().to_owned();
    let (answered, requests) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok(call) = exec.next_call().await {
            let answer = answer_on_host(&call.request, &*file_store).await;
            answered.send(call.request.clone()).unwrap();
            call.answer(answer);
        }
    });
    let mut codex = AppServer::start(&Assets::built().codex, scratch.path())
        .await
        .unwrap();
    // A model Codex knows, which gets its `apply_patch` tool.
    let thread = codex
        .start_thread(
            "gpt-5.5",
            workspace.to_str().unwrap(),
            tools,
            model.url(),
            &url,
        )
        .await
        .unwrap();
    (scratch, codex, model, thread, requests)
}

/// A model call's answer: one output item, then the response's end.
fn model_answer(item: Value) -> Vec<Value> {
    vec![
        json!({"type": "response.output_item.done", "item": item}),
        json!({"type": "response.completed", "response": {"id": "response"}}),
    ]
}

#[tokio::test]
#[ignore = "requires src/harness/image/build.py"]
async fn real_codex_runs_a_turn_whose_model_call_haas_answers() {
    let workspace = tempfile::tempdir().unwrap();
    let (_scratch, mut codex, mut model, thread, _workspace_requests) =
        start_codex(workspace.path(), &[]).await;
    codex.start_turn(&thread, "Say hi.").await.unwrap();

    let mut user_inputs = Vec::new();
    let mut turn_statuses = Vec::new();
    loop {
        tokio::select! {
            call = model.next_call() => {
                let call = call.unwrap();
                let mut user_input = call.request["input"].as_array().unwrap().last().unwrap().clone();
                // Codex names each item with a fresh ID.
                user_input.as_object_mut().unwrap().remove("id");
                user_inputs.push(user_input);
                call.answer(model_answer(json!({
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "hi"}],
                })));
            }
            message = codex.next_message() => {
                let CodexMessage::Notification(notification) = message.unwrap() else {
                    panic!("the thread has no tools to call");
                };
                if notification.method.starts_with("turn/") {
                    turn_statuses.push((notification.method.clone(), notification.params["turn"]["status"].clone()));
                }
                if notification.method == "turn/completed" {
                    break;
                }
            }
        }
    }

    assert_eq!(
        user_inputs,
        [json!({
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "Say hi."}],
        })]
    );
    assert_eq!(
        turn_statuses,
        [
            ("turn/started".to_owned(), Value::from("inProgress")),
            ("turn/completed".to_owned(), Value::from("completed")),
        ]
    );
}

#[tokio::test]
#[ignore = "requires src/harness/image/build.py"]
async fn real_codex_runs_a_command_in_the_workspace_to_completion() {
    let workspace = tempfile::tempdir().unwrap();
    let (_scratch, mut codex, mut model, thread, mut workspace_requests) =
        start_codex(workspace.path(), &[]).await;
    codex.start_turn(&thread, "Run echo hi.").await.unwrap();

    let mut command_output = None;
    loop {
        tokio::select! {
            call = model.next_call() => {
                let call = call.unwrap();
                let last_input = call.request["input"].as_array().unwrap().last().unwrap();
                if last_input["type"] == "function_call_output" {
                    command_output = Some(last_input["output"].as_str().unwrap().to_owned());
                    call.answer(model_answer(json!({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "Done."}],
                    })));
                } else {
                    call.answer(model_answer(json!({
                        "type": "function_call",
                        "call_id": "call",
                        "name": "exec_command",
                        "arguments": json!({"cmd": "echo hi"}).to_string(),
                    })));
                }
            }
            message = codex.next_message() => {
                if matches!(message.unwrap(), CodexMessage::Notification(notification) if notification.method == "turn/completed") {
                    break;
                }
            }
        }
    }

    // Codex's environment variables lead its commands, but not its file operations, and hold
    // fresh IDs.
    let mut commands = Vec::new();
    while let Ok(request) = workspace_requests.try_recv() {
        if matches!(&request.tool, WorkspaceTool::Shell(shell) if shell.argv[0] == "env") {
            commands.push(request);
        }
    }
    let WorkspaceTool::Shell(shell) = &mut commands[0].tool else {
        unreachable!();
    };
    shell.argv.drain(..shell.argv.len() - 3);
    assert_eq!(
        commands,
        [WorkspaceRequest {
            tool: WorkspaceTool::Shell(ShellRequest {
                argv: vec!["/bin/bash".into(), "-lc".into(), "echo hi".into()],
                workdir: workspace.path().to_str().unwrap().to_owned(),
                stdin: None,
                tty: false,
                yield_time_ms: None,
                timeout_ms: None,
                after_exit: AfterExit::KillGroup,
            }),
            checkpoint: false,
        }]
    );
    let command_output = command_output.unwrap();
    assert!(
        command_output.contains("Process exited with code 0")
            && command_output.ends_with("Output:\nhi\n"),
        "{command_output}"
    );
}

#[tokio::test]
#[ignore = "requires src/harness/image/build.py"]
async fn real_codex_applies_a_patch_to_the_workspace_files() {
    let workspace = tempfile::tempdir().unwrap();
    std::fs::write(workspace.path().join("README.md"), "old\n").unwrap();
    let (_scratch, mut codex, mut model, thread, _workspace_requests) =
        start_codex(workspace.path(), &[]).await;
    codex.start_turn(&thread, "Edit the files.").await.unwrap();

    let mut patch_output = None;
    loop {
        tokio::select! {
            call = model.next_call() => {
                let call = call.unwrap();
                let last_input = call.request["input"].as_array().unwrap().last().unwrap();
                if last_input["type"] == "custom_tool_call_output" {
                    patch_output = Some(last_input["output"].as_str().unwrap().to_owned());
                    call.answer(model_answer(json!({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "Done."}],
                    })));
                } else {
                    call.answer(model_answer(json!({
                        "type": "custom_tool_call",
                        "call_id": "call",
                        "name": "apply_patch",
                        "input": "*** Begin Patch\n*** Add File: notes/hello.txt\n+hello\n\
                                  *** Update File: README.md\n@@\n-old\n+new\n*** End Patch\n",
                    })));
                }
            }
            message = codex.next_message() => {
                if matches!(message.unwrap(), CodexMessage::Notification(notification) if notification.method == "turn/completed") {
                    break;
                }
            }
        }
    }

    assert_eq!(
        std::fs::read_to_string(workspace.path().join("notes/hello.txt")).unwrap(),
        "hello\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("README.md")).unwrap(),
        "new\n"
    );
    let patch_output = patch_output.unwrap();
    assert!(
        patch_output
            .ends_with("Success. Updated the following files:\nA notes/hello.txt\nM README.md\n"),
        "{patch_output}"
    );
}

#[tokio::test]
#[ignore = "requires src/harness/image/build.py"]
async fn real_codex_hands_a_call_to_one_of_the_threads_tools_to_haas() {
    let workspace = tempfile::tempdir().unwrap();
    let lookup = ToolDefinition {
        name: "lookup".to_owned(),
        description: "Read a ticket.".to_owned(),
        parameters: json!({
            "type": "object",
            "properties": {"ticket": {"type": "integer"}},
            "required": ["ticket"],
        }),
    };
    let (_scratch, mut codex, mut model, thread, _workspace_requests) =
        start_codex(workspace.path(), &[lookup]).await;
    codex.start_turn(&thread, "Read ticket 7.").await.unwrap();

    let mut offered_tools = Vec::new();
    let mut tool_calls = Vec::new();
    let mut tool_output = None;
    loop {
        tokio::select! {
            call = model.next_call() => {
                let call = call.unwrap();
                let last_input = call.request["input"].as_array().unwrap().last().unwrap();
                if last_input["type"] == "function_call_output" {
                    tool_output = Some(last_input["output"].clone());
                    call.answer(model_answer(json!({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "Done."}],
                    })));
                } else {
                    offered_tools = call.request["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|tool| tool["name"].as_str().unwrap_or_default().to_owned())
                        .collect();
                    call.answer(model_answer(json!({
                        "type": "function_call",
                        "call_id": "call",
                        "name": "lookup",
                        "arguments": json!({"ticket": 7}).to_string(),
                    })));
                }
            }
            message = codex.next_message() => match message.unwrap() {
                CodexMessage::ToolCall(call) => {
                    tool_calls.push((call.thread.clone(), call.call_id.clone(), call.call.clone()));
                    codex
                        .answer_tool_call(call, ToolResult::Output("Ticket 7 is open.".to_owned()))
                        .await
                        .unwrap();
                }
                CodexMessage::Notification(notification) => {
                    if notification.method == "turn/completed" {
                        break;
                    }
                }
            },
        }
    }

    assert!(
        offered_tools.iter().any(|tool| tool == "lookup")
            && !offered_tools
                .iter()
                .any(|tool| tool == "request_user_input"),
        "{offered_tools:?}"
    );
    assert_eq!(
        tool_calls,
        [(
            thread,
            "call".to_owned(),
            ToolCall {
                name: "lookup".to_owned(),
                arguments: json!({"ticket": 7}),
            },
        )]
    );
    assert_eq!(tool_output, Some(json!("Ticket 7 is open.")));
}
