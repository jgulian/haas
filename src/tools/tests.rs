use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use super::{AgentRequest, AgentResponse, WorkspaceRequest, WorkspaceResult};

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
}

#[test]
fn unknown_fields_and_tools_are_rejected() {
    let unknown_field = json!({ "tool": "shell", "argv": ["ls"], "workdir": "/", "after_exit": "kill_group", "env": {} });
    let unknown_tool = json!({ "tool": "delete_file", "path": "/a" });
    let unknown_input = json!({ "agent": "interact", "thread": 1, "input": "delete" });
    assert!(serde_json::from_value::<WorkspaceRequest>(unknown_field).is_err());
    assert!(serde_json::from_value::<WorkspaceRequest>(unknown_tool).is_err());
    assert!(serde_json::from_value::<AgentRequest>(unknown_input).is_err());
}
