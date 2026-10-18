use serde_json::{Value, json};

use super::app_server::AppServer;
use crate::harness::{Assets, relay::model::ModelRelay};

#[tokio::test]
#[ignore = "requires src/harness/image/build.py"]
async fn real_codex_runs_a_turn_whose_model_call_haas_answers() {
    let codex_home = tempfile::tempdir().unwrap();
    let workdir = tempfile::tempdir().unwrap();
    let mut model = ModelRelay::start().await.unwrap();
    let mut codex = AppServer::start(&Assets::built().codex, codex_home.path())
        .await
        .unwrap();
    let thread = codex
        .start_thread("gpt-5", workdir.path(), &model.base_url())
        .await
        .unwrap();
    codex.start_turn(&thread, "Say hi.").await.unwrap();

    let mut user_inputs = Vec::new();
    let mut turn_statuses = Vec::new();
    loop {
        tokio::select! {
            call = model.next_call() => {
                let call = call.unwrap();
                let mut user_input = call.body["input"].as_array().unwrap().last().unwrap().clone();
                // Codex names each item with a fresh ID.
                user_input.as_object_mut().unwrap().remove("id");
                user_inputs.push(user_input);
                call.answer(vec![
                    json!({
                        "type": "response.output_item.done",
                        "item": {
                            "type": "message",
                            "role": "assistant",
                            "content": [{"type": "output_text", "text": "hi"}],
                        },
                    }),
                    json!({"type": "response.completed", "response": {"id": "response"}}),
                ]);
            }
            notification = codex.next_notification() => {
                let notification = notification.unwrap();
                if notification.method.starts_with("turn/") {
                    turn_statuses.push((notification.method.clone(), notification.params["turn"]["status"].clone()));
                }
                if notification.method == "turn/completed" {
                    break;
                }
            }
        }
    }

    assert_eq!(
        user_inputs,
        [json!({
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "Say hi."}],
        })]
    );
    assert_eq!(
        turn_statuses,
        [
            ("turn/started".to_owned(), Value::from("inProgress")),
            ("turn/completed".to_owned(), Value::from("completed")),
        ]
    );
}
