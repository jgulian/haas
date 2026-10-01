use serde_json::json;

use super::*;

#[test]
fn completed_items_project_to_content() {
    let message = json!({ "type": "agentMessage", "id": "m1", "text": "Hi" });
    assert_eq!(
        Native::Item(message).item_event(),
        Some(Event::ContentUpdated {
            message_id: "m1".into(),
            part_id: "m1".into(),
            kind: ContentKind::Text,
            text: "Hi".into()
        })
    );
    let reasoning =
        json!({ "type": "reasoning", "id": "r1", "summary": ["a", "b"], "content": [] });
    assert!(
        matches!(Native::Item(reasoning).item_event(), Some(Event::ContentUpdated { kind: ContentKind::Reasoning, text, .. }) if text == "a\n\nb")
    );
    let hidden = json!({ "type": "reasoning", "id": "r2", "summary": [], "content": [] });
    assert_eq!(Native::Item(hidden).item_event(), None);
    assert_eq!(
        Native::Item(json!({ "type": "userMessage", "id": "u1" })).item_event(),
        None
    );
}
