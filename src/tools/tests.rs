use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use super::{AgentRequest, AgentResponse, Ask, AskAnswer, WorkspaceRequest, WorkspaceResult};

/// Every fixture decodes as `T` and encodes back unchanged.
fn round_trips<T: Serialize + DeserializeOwned>(fixtures: &Value) {
    for fixture in fixtures.as_array().unwrap() {
        let decoded: T = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(&serde_json::to_value(decoded).unwrap(), fixture);
    }
}

#[test]
fn the_tool_fixtures_round_trip() {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/tools.json")).unwrap();

    round_trips::<WorkspaceRequest>(&fixtures["workspace_requests"]);
    round_trips::<WorkspaceResult>(&fixtures["workspace_results"]);
    round_trips::<AgentRequest>(&fixtures["agent_requests"]);
    round_trips::<AgentResponse>(&fixtures["agent_responses"]);
    round_trips::<Ask>(&fixtures["client_requests"]);
    round_trips::<AskAnswer>(&fixtures["client_answers"]);
}

#[test]
fn unknown_fields_and_tools_are_rejected() {
    let unknown_field = json!({ "tool": "shell", "argv": ["ls"], "workdir": "/", "env": {} });
    let unknown_tool = json!({ "tool": "read_file", "path": "/a" });
    let unknown_input = json!({ "agent": "interact", "thread": 1, "input": "delete" });
    assert!(serde_json::from_value::<WorkspaceRequest>(unknown_field).is_err());
    assert!(serde_json::from_value::<WorkspaceRequest>(unknown_tool).is_err());
    assert!(serde_json::from_value::<AgentRequest>(unknown_input).is_err());
    assert!(serde_json::from_value::<AskAnswer>(json!({ "dismissed": false })).is_err());
}
