use rmpv::Value;
use serde_json::json;

use super::AgentEvent;

#[test]
fn a_turn_end_reads_back_from_its_capability_message_with_its_history() {
    // Setup
    let item = serde_json::from_value(json!({
        "type": "function_call",
        "call_id": "call",
        "name": "shell",
        "arguments": "{}",
    }))
    .unwrap();
    let turn_ended = AgentEvent::TurnEnded {
        history: vec![item],
    };

    // Execution
    let read_back = AgentEvent::from(Value::from(turn_ended.clone()));

    // Checks
    assert_eq!(read_back, turn_ended);
}
