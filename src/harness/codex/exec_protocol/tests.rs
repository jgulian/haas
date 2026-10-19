use serde_json::Value;

use super::CodexRequest;

#[test]
fn what_codex_and_its_exec_server_sent_encodes_back_unchanged() {
    // Each request Codex 0.163 sent in the Codex tests, without its ID, and its own exec-server's
    // answer.
    let exchanges: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/codex_exec_server.json"
    ))
    .unwrap();
    for exchange in exchanges {
        let request: CodexRequest = serde_json::from_value(exchange["request"].clone()).unwrap();
        let answer = request.answer(exchange["answer"].clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), exchange["request"]);
        assert_eq!(serde_json::to_value(&answer).unwrap(), exchange["answer"]);
    }
}
