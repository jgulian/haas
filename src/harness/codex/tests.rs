use std::time::SystemTime;

use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::Codex;
use crate::{
    domain::{Domain, FirecrackerSpecification, FirecrackerVm},
    harness::{
        open_responses,
        standard::{
            FromHarness, Harness, HarnessConfiguration, HarnessFault, ToHarness,
            tests::next_request_answering_capabilities,
        },
    },
    testing,
};

#[tokio::test]
async fn a_tool_without_a_description_is_unsupported() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();
    let add = open_responses::FunctionTool {
        name: "add".into(),
        description: None,
        parameters: Some(json!({"type": "object", "properties": {}})),
        strict: None,
    };
    let setup = HarnessConfiguration {
        model: "gpt-5.5".into(),
        tools: vec![add],
    };

    let mut codex = Codex::start(&setup, &vm).await.unwrap();
    let (_, mut inbox) = mpsc::unbounded_channel();
    let (requests, _) = mpsc::unbounded_channel();

    let ran = codex.run(&vm, &mut inbox, &requests).await;
    vm.kill().await;

    let Err(HarnessFault::Unsupported(detail)) = ran else {
        panic!("Codex doesn't run with a tool it can't take");
    };
    assert_eq!(
        detail,
        r#"Codex needs a description and parameters for the tool "add""#
    );
}

#[tokio::test]
async fn a_command_the_model_runs_goes_to_the_exec_server() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();
    let setup = HarnessConfiguration {
        model: "gpt-5.5".into(),
        tools: Vec::new(),
    };
    let mut codex = Codex::start(&setup, &vm).await.unwrap();
    let (to_harness, mut inbox) = mpsc::unbounded_channel();
    let (requests, mut from_harness) = mpsc::unbounded_channel();
    let running = tokio::spawn(async move {
        let ran = codex.run(&vm, &mut inbox, &requests).await;

        (ran, vm)
    });

    // Request: the user asks Codex to run a command.
    to_harness
        .send(ToHarness::Message("Run echo hi".into()))
        .unwrap();

    // Request: Codex calls the model, once its exec server has answered its setup.
    let Some(FromHarness::ModelCall { call, .. }) =
        next_request_answering_capabilities(&mut from_harness, &to_harness, answer_exec_server)
            .await
    else {
        panic!("Codex calls the model");
    };

    // Response: the model runs `echo hi`.
    let run_echo = open_responses::Item::FunctionCall(open_responses::FunctionCall {
        id: None,
        call_id: "call_echo".into(),
        name: "exec_command".into(),
        arguments: r#"{"cmd":"echo hi"}"#.into(),
        status: None,
    });
    let response = open_responses::Response {
        id: "response".into(),
        status: "completed".into(),
        output: vec![run_echo],
        ..open_responses::Response::default()
    };
    to_harness
        .send(ToHarness::ModelAnswer { call, response })
        .unwrap();

    // Request: Codex asks its exec server to start `echo hi`.
    let Some(FromHarness::ToCapability {
        capability,
        message,
    }) = from_harness.recv().await
    else {
        panic!("Codex starts a process");
    };

    drop(to_harness);
    let (ran, vm) = running.await.unwrap();
    vm.kill().await;

    ran.unwrap();
    assert_eq!(capability, "codex_exec_server");
    assert_eq!(
        message["params"]["argv"],
        json!(["/bin/sh", "-lc", "echo hi"])
    );
}

pub(crate) fn answer_exec_server(request: &Value) -> Option<Value> {
    match request["method"].as_str()? {
        "initialize" => Some(json!({
            "id": request["id"],
            "result": {
                "sessionId": "session",
                "environmentInfo": {"shell": {"name": "sh", "path": "/bin/sh"}, "cwd": "file:///"},
            },
        })),
        "fs/getMetadata" => Some(json!({
            "id": request["id"],
            "error": {"code": -32004, "message": "No such file or directory"},
        })),
        _ => None,
    }
}
