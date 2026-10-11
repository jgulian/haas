use serde_json::json;

use super::*;

#[test]
fn completed_items_project_to_content() {
    let message = json!({ "type": "agentMessage", "id": "m1", "text": "Hi" });
    assert_eq!(
        Native::Item(message).item_event(),
        Some(Event::Content {
            message_id: "m1".into(),
            part_id: "m1".into(),
            kind: ContentKind::Text,
            text: "Hi".into()
        })
    );
    let reasoning =
        json!({ "type": "reasoning", "id": "r1", "summary": ["a", "b"], "content": [] });
    assert!(
        matches!(Native::Item(reasoning).item_event(), Some(Event::Content { kind: ContentKind::Reasoning, text, .. }) if text == "a\n\nb")
    );
    let hidden = json!({ "type": "reasoning", "id": "r2", "summary": [], "content": [] });
    assert_eq!(Native::Item(hidden).item_event(), None);
    assert_eq!(
        Native::Item(json!({ "type": "userMessage", "id": "u1" })).item_event(),
        None
    );
}

#[test]
fn a_model_marker_logged_before_compaction_reads_as_leading_context() {
    let marker = json!({ "kind": "model", "value": { "initial_context": 2 } });
    assert!(matches!(
        Native::deserialize(&marker),
        Ok(Native::Model {
            initial_context: 2,
            compacted: 0
        })
    ));
}
