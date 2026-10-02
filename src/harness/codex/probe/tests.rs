use codex_code_mode_protocol::{CodeModeToolKind, grpc::code_mode_host_client::CodeModeHostClient};

use super::*;

fn clock_definition() -> grpc::ToolDefinition {
    grpc::ToolDefinition {
        name: "clock__curr_time".into(),
        tool_name: Some(grpc::ToolName {
            name: "curr_time".into(),
            namespace: Some("clock".into()),
        }),
        description: "Return the current time in UTC.".into(),
        kind: grpc::ToolKind::Function as i32,
        input_schema_json: None,
        output_schema_json: None,
    }
}

#[tokio::test]
async fn an_execute_request_lists_exactly_the_tools_codex_sent() {
    let probe = Probe::start().await.unwrap();
    let listed = probe.expect("call_probe");
    let mut client = CodeModeHostClient::connect(probe.url().to_owned())
        .await
        .unwrap();
    let mut session = client
        .open_session(grpc::OpenSessionRequest {
            cell_execution_limits: None,
        })
        .await
        .unwrap()
        .into_inner();
    let Some(grpc::session_event::Event::Opened(opened)) =
        session.message().await.unwrap().unwrap().event
    else {
        panic!("a session opens first");
    };
    let request = grpc::ExecuteRequest {
        session_id: opened.session_id,
        execution_id: "execution_1".into(),
        tool_call_id: "call_probe".into(),
        source: "exit();".into(),
        enabled_tools: vec![clock_definition()],
        yield_time_ms: Some(10_000),
        max_output_tokens: None,
    };
    let mut events = client.execute(request.clone()).await.unwrap().into_inner();
    let Some(grpc::execute_event::Event::Started(started)) =
        events.message().await.unwrap().unwrap().event
    else {
        panic!("the execution starts first");
    };
    assert_eq!(started.execution_id, "execution_1");
    let Some(grpc::execute_event::Event::Outcome(outcome)) =
        events.message().await.unwrap().unwrap().event
    else {
        panic!("then it has an outcome");
    };
    assert!(matches!(
        outcome.outcome,
        Some(grpc::execution_outcome::Outcome::Completed(_))
    ));
    assert_eq!(
        listed.await.unwrap(),
        [NestedTool {
            name: "clock__curr_time".into(),
            tool: "curr_time".into(),
            namespace: Some("clock".into()),
            global_name: "clock__curr_time".into(),
            description: "Return the current time in UTC.".into(),
            kind: CodeModeToolKind::Function,
        }]
    );
    // Nothing else runs here.
    assert!(client.execute(request).await.is_err());
}

#[test]
fn the_probe_answers_with_one_exec_call() {
    let events = exec_call_events("call_probe");
    let done: Vec<&Value> = events
        .iter()
        .filter(|event| event["type"] == "response.output_item.done")
        .map(|event| &event["item"])
        .collect();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0]["type"], "custom_tool_call");
    assert_eq!(done[0]["name"], "exec");
    assert_eq!(done[0]["call_id"], "call_probe");
}
