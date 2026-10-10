use serde_json::json;

use super::*;
use crate::{
    database::{EntryType, EventId, Issuer},
    harness::test_support::TestStore,
};

fn row(data: Value) -> LogRow {
    LogRow {
        event_id: EventId(1),
        entry_type: EntryType::Request,
        target: None,
        responds_to: None,
        data,
        issuer: Issuer::Harness,
    }
}

fn url(mime: &str, bytes: &[u8]) -> String {
    format!("data:{mime};base64,{}", STANDARD.encode(bytes))
}

#[tokio::test]
async fn images_are_stored_once_and_read_back_exactly() {
    let test = TestStore::new();
    let png = url("image/png", b"png bytes");
    let jpeg = url("image/jpeg", b"jpeg bytes");
    let original = json!({
        "input": [
            { "type": "input_image", "image_url": png, "detail": "high" },
            { "type": "function_call_output", "output": [{ "image_url": png }, { "url": jpeg }] },
        ],
    });
    let mut images = LogImages::new(test.store.clone());
    let mut first = original.clone();
    images.detach(&mut first).await.unwrap();
    let mut second = original.clone();
    images.detach(&mut second).await.unwrap();

    assert_eq!(first, second);
    let reference = first["input"][0]["image_url"].as_str().unwrap();
    assert!(reference.starts_with("haas-file:image/png;files/"));
    assert_eq!(first["input"][1]["output"][0]["image_url"], reference);
    assert!(!first.to_string().contains("base64"));
    let prefix = ObjectKey::new("files").unwrap();
    assert_eq!(test.store.list(&prefix).await.unwrap().len(), 2);

    // A new session reads the images from the store.
    let mut rows = [row(first)];
    LogImages::new(test.store.clone())
        .attach(&mut rows)
        .await
        .unwrap();
    assert_eq!(rows[0].data, original);
}

#[tokio::test]
async fn strings_that_are_not_canonical_image_urls_stay() {
    let test = TestStore::new();
    let original = json!([
        url("text/plain", b"text"),
        "data:image/png;base64,not base64",
        // The canonical encoding pads with `=`.
        "data:image/png;base64,YQ",
        format!("data:image/png;name=a;base64,{}", STANDARD.encode(b"a")),
        "haas-file:image/png;files/not-a-uuid",
        "an image",
    ]);
    let mut data = original.clone();
    let mut images = LogImages::new(test.store.clone());
    images.detach(&mut data).await.unwrap();
    assert_eq!(data, original);
    let mut rows = [row(data)];
    images.attach(&mut rows).await.unwrap();
    assert_eq!(rows[0].data, original);
}

#[tokio::test]
async fn a_missing_object_fails_and_leaves_the_rows_alone() {
    let test = TestStore::new();
    let reference = format!("haas-file:image/png;files/{}", Uuid::new_v4());
    let mut rows = [row(json!({ "image_url": reference }))];
    let result = LogImages::new(test.store.clone()).attach(&mut rows).await;
    assert!(result.is_err());
    assert_eq!(rows[0].data, json!({ "image_url": reference }));
}
