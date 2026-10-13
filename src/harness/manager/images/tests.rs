use serde_json::json;

use super::*;
use crate::harness::test_support::TestStore;

fn url(mime: &str, bytes: &[u8]) -> String {
    format!("data:{mime};base64,{}", STANDARD.encode(bytes))
}

#[tokio::test]
async fn images_are_stored_once_as_references() {
    let test = TestStore::new();
    let png = url("image/png", b"png bytes");
    let jpeg = url("image/jpeg", b"jpeg bytes");
    let original = json!({
        "input": [
            { "type": "input_image", "image_url": png, "detail": "high" },
            { "type": "function_call_output", "output": [{ "image_url": png }, { "url": jpeg }] },
        ],
    });
    let mut images = LogImages::default();
    let mut first = original.clone();
    images.detach(&*test.store, &mut first).await.unwrap();
    let mut second = original.clone();
    images.detach(&*test.store, &mut second).await.unwrap();

    assert_eq!(first, second);
    let reference = first["input"][0]["image_url"].as_str().unwrap();
    assert!(reference.starts_with("haas-file:image/png;files/"));
    assert_eq!(first["input"][1]["output"][0]["image_url"], reference);
    assert!(!first.to_string().contains("base64"));
    let prefix = ObjectKey::new("files").unwrap();
    assert_eq!(test.store.list(&prefix).await.unwrap().len(), 2);
    let key = ObjectKey::new(reference.split_once(';').unwrap().1).unwrap();
    assert_eq!(
        test.store.get_bytes(&key).await.unwrap().as_ref(),
        b"png bytes"
    );
}

#[tokio::test]
async fn strings_that_are_not_image_urls_stay() {
    let test = TestStore::new();
    let original = json!([
        url("text/plain", b"text"),
        "data:image/png;base64,not base64",
        format!("data:image/png;name=a;base64,{}", STANDARD.encode(b"a")),
        "haas-file:image/png;files/not-a-uuid",
        "an image",
    ]);
    let mut data = original.clone();
    let mut images = LogImages::default();
    images.detach(&*test.store, &mut data).await.unwrap();
    assert_eq!(data, original);
}

#[tokio::test]
async fn attaching_puts_back_the_urls_references_stand_for() {
    let test = TestStore::new();
    let png = url("image/png", b"png bytes");
    let original = json!({
        "input": [
            { "type": "input_image", "image_url": png },
            { "type": "function_call_output", "output": [{ "image_url": png }, "plain text"] },
        ],
    });
    let mut data = original.clone();
    LogImages::default()
        .detach(&*test.store, &mut data)
        .await
        .unwrap();
    assert_ne!(data, original);

    LogImages::attach(&*test.store, &mut data).await.unwrap();
    assert_eq!(data, original);
}
