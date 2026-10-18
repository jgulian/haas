use axum::http::{HeaderMap, HeaderValue, StatusCode};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;

use super::*;
use crate::{
    database::{Commit, Consistency, EntryType, ModelCaller, NewEntry},
    harness::{
        HarnessType,
        manager::tests::{plain_thread, postgres::ScratchDatabase, thread_database},
        test_support::{TestStore, endpoint},
    },
    timing::THREAD_LEASE,
    vm::Usage,
};

const INTERVAL: Duration = Duration::from_millis(20);

fn committed(commit: Commit) -> (Vec<EventId>, EventId) {
    match commit {
        Commit::Committed { ids, through } => (ids, through),
        other => panic!("expected a commit, got {other:?}"),
    }
}

#[tokio::test]
async fn a_call_waits_for_the_checkpoint_its_consistency_asks_for_then_answers_its_request() {
    let scratch = ScratchDatabase::create(None).await;
    let consistency = Consistency {
        model: true,
        ..Consistency::default()
    };
    let (database, _, thread) = thread_database(
        &scratch,
        consistency,
        |workspace| {
            let mut thread = plain_thread(workspace, HarnessType::Codex);
            thread.metadata.model_calls = ModelCaller::Harness;
            thread
        },
        "Hi",
    )
    .await;
    let message = database.read_log(thread, EventId(0), 1).await.unwrap()[0].event_id;
    let lease = database
        .claim_thread("test", THREAD_LEASE)
        .await
        .unwrap()
        .unwrap();
    let (_, through) = committed(
        lease
            .commit(
                message,
                vec![NewEntry::Request {
                    target: Target::Workspace,
                    data: json!({ "tool": "first" }),
                }],
                false,
            )
            .await
            .unwrap(),
    );

    // The workspace answers speculatively, so the model call after it waits for a checkpoint.
    let workspace = database
        .claim_workspace("workspace", THREAD_LEASE, |_| true)
        .await
        .unwrap()
        .unwrap();
    let event = workspace.next_event().await.unwrap().unwrap();
    let result = workspace
        .respond(&event, &json!("first"), None, None, &Usage::default())
        .await
        .unwrap()
        .unwrap();
    assert!(through < result);
    let (ids, _) = committed(
        lease
            .commit(
                result,
                vec![
                    NewEntry::Request {
                        target: Target::Workspace,
                        data: json!({ "tool": "checkpoint" }),
                    },
                    NewEntry::Request {
                        target: Target::Model,
                        data: json!({ "type": "model", "body": {} }),
                    },
                ],
                false,
            )
            .await
            .unwrap(),
    );
    let model = ids[1];

    let test = TestStore::new();
    let png = format!("data:image/png;base64,{}", STANDARD.encode(b"png bytes"));
    let mut body = json!({ "model": "gpt-5", "input": [{ "image_url": png }] });
    LogImages::default()
        .detach(&*test.store, &mut body)
        .await
        .unwrap();
    let reply = "data: {\"type\":\"response.completed\"}\n\n";
    let (url, received) = endpoint(StatusCode::OK, reply).await;
    let mut headers = HeaderMap::new();
    headers.insert("authorization", HeaderValue::from_static("Bearer secret"));
    let client = Client::new();
    let mut call = HarnessCall::new(model, NativeCall { url, headers }, body);
    call.progress(&lease, &database, &*test.store, &client, INTERVAL)
        .await
        .unwrap();
    assert!(received.lock().unwrap().is_empty());

    let event = workspace.next_event().await.unwrap().unwrap();
    assert_eq!(event.request, ids[0]);
    workspace
        .respond(
            &event,
            &json!("checkpoint"),
            None,
            Some("saves/1"),
            &Usage::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            call.progress(&lease, &database, &*test.store, &client, INTERVAL)
                .await
                .unwrap();
            let rows = database.read_log(thread, model, 100).await.unwrap();
            if let Some(row) = rows.into_iter().find(|row| row.responds_to == Some(model)) {
                return row;
            }
        }
    })
    .await
    .expect("the released call is sent and answered");

    assert_eq!(answer.entry_type, EntryType::Response);
    assert_eq!(
        answer.data,
        json!({ "type": "model", "events": [{ "type": "response.completed" }] })
    );
    let received = received.lock().unwrap();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].0["authorization"], "Bearer secret");
    // The upstream gets the image itself, as a client would send it.
    assert_eq!(received[0].1["input"][0]["image_url"], json!(png));
}
