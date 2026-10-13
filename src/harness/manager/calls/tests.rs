use axum::http::{HeaderMap, HeaderValue, StatusCode};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use tempfile::TempDir;

use super::*;
use crate::{
    database::{
        Append, Commit, Consistency, EntryType, Keyed, ModelCaller, NewEntry, NewThread,
        ThreadMetadata,
    },
    harness::{
        HarnessType,
        test_support::{TestStore, endpoint},
    },
    timing::THREAD_LEASE,
    vm::{DeviceConfig, Usage},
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
    let directory = TempDir::new().unwrap();
    let url = format!(
        "sqlite:{}?mode=rwc",
        directory.path().join("haas.sqlite").display()
    );
    let database = Database::open(&url).await.unwrap();
    let Keyed::Created(workspace) = database
        .create_workspace(
            None,
            None,
            &DeviceConfig::default(),
            None,
            Consistency {
                model: true,
                ..Consistency::default()
            },
            None,
        )
        .await
        .unwrap()
    else {
        unreachable!("a workspace without a key is always created");
    };
    let thread = NewThread {
        parent_thread_id: None,
        workspace_id: workspace,
        harness: HarnessType::Codex,
        system_prompt: None,
        available_tools: json!([]),
        metadata: ThreadMetadata {
            model: "gpt-5".into(),
            name: None,
            agent: None,
            reasoning_effort: None,
            forked_through: None,
            depth: 0,
            model_calls: ModelCaller::Harness,
        },
    };
    let Some(Keyed::Created(thread)) = database.create_thread(&thread, None).await.unwrap() else {
        unreachable!("the workspace is alive");
    };
    let Append::Appended(message) = database
        .append_response(
            thread,
            None,
            &json!({ "type": "user_message", "text": "Hi" }),
        )
        .await
        .unwrap()
    else {
        unreachable!("the thread is alive");
    };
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
    let answer = loop {
        call.progress(&lease, &database, &*test.store, &client, INTERVAL)
            .await
            .unwrap();
        let rows = database.read_log(thread, model, 100).await.unwrap();
        if let Some(row) = rows.into_iter().find(|row| row.responds_to == Some(model)) {
            break row;
        }
    };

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
