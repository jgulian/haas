mod standard;

use std::collections::HashMap;

use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse, Response},
    routing::post,
};
use rstest::{fixture, rstest};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use self::standard::RunningHarness;
use super::Codex;
use harness_standard::{FromHarness, McpServer, MetadataUpdate, ToHarness, UserMessage};

#[fixture]
async fn codex() -> RunningHarness {
    RunningHarness::start::<Codex>(HashMap::new(), answer_exec_server, None).await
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

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn a_restored_codex_does_not_initialize_its_exec_server_again() {
    let mut codex = RunningHarness::start::<Codex>(HashMap::new(), answer_exec_server, None).await;

    // Request: the user asks Codex to say hi, and Codex is saved once it calls the model.
    codex.send(ToHarness::UserMessage(UserMessage::Steer {
        text: "Say hi".into(),
        interrupt: false,
    }));
    let FromHarness::ModelCall { .. } = codex.next_request().await else {
        panic!("Codex calls the model");
    };
    let checkpoint = codex.checkpoint().await;
    codex.finish().await.unwrap();

    // Request: the restored Codex calls the model again, and the user interrupts its turn.
    let mut restored =
        RunningHarness::start::<Codex>(HashMap::new(), answer_exec_server, Some(checkpoint)).await;
    let mut sent_to_exec_server = Vec::new();
    loop {
        match restored.next_message().await {
            FromHarness::ToCapability {
                capability,
                message,
            } => {
                if let Some(answer) = answer_exec_server(&message) {
                    restored.send(ToHarness::FromCapability {
                        capability,
                        message: answer,
                    });
                }
                sent_to_exec_server.push(message["method"].clone());
            }
            FromHarness::ModelCall { .. } => {
                restored.send(ToHarness::UserMessage(UserMessage::Interrupt));
            }
            FromHarness::Metadata(MetadataUpdate::ThreadEnded(_)) => break,
            _ => {}
        }
    }

    restored.finish().await.unwrap();
    assert!(
        !sent_to_exec_server.contains(&json!("initialize")),
        "The restored Codex sent its exec server {sent_to_exec_server:?}"
    );
}

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn an_exec_request_open_at_a_checkpoint_is_answered_after_a_restore() {
    let mut codex = RunningHarness::start::<Codex>(HashMap::new(), answer_exec_server, None).await;

    // Request: the user asks Codex to run a command, and the model runs `echo hi`.
    codex.send(ToHarness::UserMessage(UserMessage::Steer {
        text: "Run echo hi".into(),
        interrupt: false,
    }));
    let FromHarness::ModelCall { call, .. } = codex.next_request().await else {
        panic!("Codex calls the model");
    };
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

    // Request: Codex asks its exec server to start `echo hi`, and is saved before the exec
    // server answers.
    let FromHarness::ToCapability {
        capability,
        message: start,
    } = codex.next_message().await
    else {
        panic!("Codex starts a process");
    };
    let checkpoint = codex.checkpoint().await;
    codex.finish().await.unwrap();

    // Response: the exec server refuses the restored Codex's process.
    let mut restored =
        RunningHarness::start::<Codex>(HashMap::new(), answer_exec_server, Some(checkpoint)).await;
    restored.send(ToHarness::FromCapability {
        capability,
        message: json!({
            "id": start["id"],
            "error": {"code": -32000, "message": "No room for a process"},
        }),
    });

    // Request: the restored Codex calls the model with the command's failure.
    let FromHarness::ModelCall { request, .. } = restored.next_request().await else {
        panic!("The restored Codex calls the model");
    };

    restored.finish().await.unwrap();
    let Some(open_responses::Input::Items(input)) = request.input else {
        panic!("Codex sends its input as items");
    };
    let Some(open_responses::Item::FunctionCallOutput(failed)) = input.last() else {
        panic!("Codex's last input is the command's result");
    };
    assert_eq!(failed.call_id, "call_echo");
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

#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn an_mcp_server_s_tools_reach_the_model_and_its_calls_reach_the_server() {
    // Setup
    let calculator = McpServer {
        url: serve_calculator().await,
        credentials: Some("test".into()),
    };
    let mut codex = RunningHarness::start::<Codex>(
        HashMap::from([("calculator".into(), calculator)]),
        answer_exec_server,
        None,
    )
    .await;
    let add = open_responses::FunctionTool {
        name: "mcp__calculator__add".into(),
        description: Some("Adds two numbers".into()),
        parameters: Some(json!({
            "type": "object",
            "properties": {"a": {"type": "number"}, "b": {"type": "number"}},
            "required": ["a", "b"],
        })),
        strict: Some(false),
    };

    // Request: the user asks for a sum.
    codex.send(ToHarness::UserMessage(UserMessage::Steer {
        text: "What's 2 + 3?".into(),
        interrupt: false,
    }));

    // Request: Codex calls the model with the calculator's tools.
    let FromHarness::ModelCall { call, request, .. } = codex.next_request().await else {
        panic!("A message makes a model call");
    };

    // Response: the model calls the calculator's `add`.
    let call_add = open_responses::Item::FunctionCall(open_responses::FunctionCall {
        id: None,
        call_id: "call_add".into(),
        name: add.name.clone(),
        arguments: r#"{"a":2,"b":3}"#.into(),
        status: None,
    });
    let response = open_responses::Response {
        id: "response".into(),
        status: "completed".into(),
        output: vec![call_add],
        ..open_responses::Response::default()
    };
    codex.send(ToHarness::ModelAnswer { call, response });

    // Request: Codex calls the model with what the calculator's `add` gave.
    let FromHarness::ModelCall {
        request: answered, ..
    } = codex.next_request().await
    else {
        panic!("A tool's result makes a model call");
    };

    // Checks
    codex.finish().await.unwrap();
    let tools = request.tools.unwrap();
    assert_eq!(tools.iter().find(|tool| tool.name == add.name), Some(&add));
    let Some(open_responses::Input::Items(items)) = answered.input else {
        panic!("Codex gives the model its history as items");
    };
    let Some(open_responses::Item::FunctionCallOutput(added)) = items.last() else {
        panic!("The tool's result is the last thing the model sees");
    };
    // Codex puts how long the call took before the result.
    let open_responses::Content::Parts(parts) = &added.output else {
        panic!("Codex gives an MCP tool's result as parts");
    };
    assert_eq!(
        (added.call_id.as_str(), parts.last()),
        (
            "call_add",
            Some(&open_responses::ContentPart::InputText { text: "5".into() })
        )
    );
}

/// Serves an MCP server whose one tool, `add`, answers 5, to clients with the bearer token `test`.
/// Returns its URL.
async fn serve_calculator() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let calculator = Router::new().route("/mcp", post(answer_calculator));
    tokio::spawn(async move { axum::serve(listener, calculator).await.unwrap() });

    url
}

async fn answer_calculator(headers: HeaderMap, Json(request): Json<Value>) -> Response {
    if headers
        .get(AUTHORIZATION)
        .is_none_or(|token| token != "Bearer test")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if request.get("id").is_none() {
        return StatusCode::ACCEPTED.into_response();
    }
    let result = match request["method"].as_str() {
        Some("initialize") => json!({
            "protocolVersion": request["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "calculator", "version": "1"},
        }),
        Some("tools/list") => json!({"tools": [{
            "name": "add",
            "description": "Adds two numbers",
            "inputSchema": {
                "type": "object",
                "properties": {"a": {"type": "number"}, "b": {"type": "number"}},
                "required": ["a", "b"],
            },
        }]}),
        Some("tools/call") => json!({"content": [{"type": "text", "text": "5"}]}),
        _ => {
            let error = json!({"code": -32601, "message": "Method not found"});
            return Json(json!({"jsonrpc": "2.0", "id": request["id"], "error": error}))
                .into_response();
        }
    };

    Json(json!({"jsonrpc": "2.0", "id": request["id"], "result": result})).into_response()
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
