use serde_json::{Value, json};

use super::{app_server::AppServer, exec_server};
use crate::{
    harness::{Assets, relay::model},
    tools::{
        AfterExit, CommandResult, ShellRequest, WorkspaceRequest, WorkspaceResult, WorkspaceTool,
    },
};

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
    let codex_home = tempfile::tempdir().unwrap();
    let mut model = model::start().await.unwrap();
    let exec = exec_server::start().await.unwrap();
    let mut codex = AppServer::start(&Assets::built().codex, codex_home.path())
        .await
        .unwrap();
    let thread = codex
        .start_thread("gpt-5", "/workspace", model.url(), exec.url())
        .await
        .unwrap();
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
            notification = codex.next_notification() => {
                let notification = notification.unwrap();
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
    let codex_home = tempfile::tempdir().unwrap();
    let mut model = model::start().await.unwrap();
    let mut exec = exec_server::start().await.unwrap();
    let mut codex = AppServer::start(&Assets::built().codex, codex_home.path())
        .await
        .unwrap();
    let thread = codex
        .start_thread("gpt-5", "/workspace", model.url(), exec.url())
        .await
        .unwrap();
    codex.start_turn(&thread, "Run echo hi.").await.unwrap();

    let mut workspace_requests = Vec::new();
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
            call = exec.next_call() => {
                let call = call.unwrap();
                workspace_requests.push(call.request.clone());
                call.answer(WorkspaceResult::Command(CommandResult {
                    output: "hi\n".to_owned(),
                    exit_code: Some(0),
                    session_id: None,
                    timed_out: false,
                    wall_time_ms: 1,
                }));
            }
            notification = codex.next_notification() => {
                if notification.unwrap().method == "turn/completed" {
                    break;
                }
            }
        }
    }

    // Codex's environment variables lead the command; they hold fresh IDs.
    let WorkspaceTool::Shell(shell) = &mut workspace_requests[0].tool else {
        panic!("the command starts with a shell request: {workspace_requests:?}");
    };
    assert_eq!(shell.argv[0], "env");
    shell.argv.drain(..shell.argv.len() - 3);
    assert_eq!(
        workspace_requests,
        [WorkspaceRequest {
            tool: WorkspaceTool::Shell(ShellRequest {
                argv: vec!["/bin/bash".into(), "-lc".into(), "echo hi".into()],
                workdir: "/workspace".to_owned(),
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
