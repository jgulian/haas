mod standard;

use rstest::{fixture, rstest};
use serde_json::{Value, json};

use self::standard::RunningHarness;
use super::Codex;
use harness_standard::{FromHarness, HarnessFault, ToHarness, UserMessage};

#[fixture]
async fn codex(#[default(Vec::new())] tools: Vec<open_responses::FunctionTool>) -> RunningHarness {
    RunningHarness::start::<Codex>(tools, answer_exec_server, None).await
}

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_restored_codex_makes_its_unanswered_model_call_again() {
    standard::a_restored_harness_makes_its_unanswered_model_call_again::<Codex>(answer_exec_server)
        .await;
}

#[rstest]
#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_tool_without_a_description_is_unsupported(
    #[future(awt)]
    #[with(vec![open_responses::FunctionTool {
        name: "add".into(),
        description: None,
        parameters: Some(json!({"type": "object", "properties": {}})),
        strict: None,
    }])]
    codex: RunningHarness,
) {
    let Err(HarnessFault::Unsupported(detail)) = codex.finish().await else {
        panic!("Codex doesn't run with a tool it can't take");
    };
    assert_eq!(
        detail,
        r#"Codex needs a description and parameters for the tool "add""#
    );
}

#[rstest]
#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_command_the_model_runs_goes_to_the_exec_server(
    #[future(awt)] mut codex: RunningHarness,
) {
    // Request: the user asks Codex to run a command.
    codex.send(ToHarness::UserMessage(UserMessage::Steer {
        text: "Run echo hi".into(),
        interrupt: false,
    }));

    // Request: Codex calls the model, once its exec server has answered its setup.
    let FromHarness::ModelCall { call, .. } = codex.next_request().await else {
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
    codex.send(ToHarness::ModelAnswer { call, response });

    // Request: Codex asks its exec server to start `echo hi`.
    let FromHarness::ToCapability {
        capability,
        message,
    } = codex.next_message().await
    else {
        panic!("Codex starts a process");
    };

    codex.finish().await.unwrap();
    assert_eq!(capability, "codex_exec_server");
    assert_eq!(
        (&message["params"]["argv"], &message["params"]["sandbox"]),
        (&json!(["/bin/sh", "-lc", "echo hi"]), &Value::Null)
    );
}

#[rstest]
#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_model_call_asks_for_the_configured_model(#[future(awt)] mut codex: RunningHarness) {
    // Request: the user asks Codex to say hi.
    codex.send(ToHarness::UserMessage(UserMessage::Steer {
        text: "Say hi".into(),
        interrupt: false,
    }));

    // Request: Codex calls the model.
    let FromHarness::ModelCall { request, .. } = codex.next_request().await else {
        panic!("Codex calls the model");
    };

    codex.finish().await.unwrap();
    assert_eq!(request.model, Some("open-test-model".into()));
}

#[rstest]
#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_history_read_gives_the_threads_turns(#[future(awt)] mut codex: RunningHarness) {
    // Request: the user asks Codex to say hi.
    codex.send(ToHarness::UserMessage(UserMessage::Steer {
        text: "Say hi".into(),
        interrupt: false,
    }));

    // Request: Codex calls the model, so its turn has started.
    let FromHarness::ModelCall { .. } = codex.next_request().await else {
        panic!("Codex calls the model");
    };

    // Request: the harness participant asks for Codex's history.
    codex.send(ToHarness::ReadHistory);
    let FromHarness::History(turns) = codex.next_request().await else {
        panic!("Codex answers with its history");
    };

    codex.finish().await.unwrap();
    let contents: Vec<&Value> = turns
        .iter()
        .flat_map(|turn| turn["items"].as_array().unwrap())
        .map(|item| &item["content"])
        .collect();
    assert_eq!(
        contents,
        [&json!([{"type": "text", "text": "Say hi", "text_elements": []}])]
    );
}

fn answer_exec_server(request: &Value) -> Option<Value> {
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
