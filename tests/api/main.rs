//! The API against a real Postgres database and file store, driven over HTTP and the websocket.
//! The harness manager is played through the public database API.

#[path = "../support/postgres.rs"]
mod postgres;
#[path = "../support/database.rs"]
#[allow(
    dead_code,
    reason = "this crate makes its rows over HTTP but for requests"
)]
mod shared;
mod support;

use std::time::Duration;

use anyhow::Result;
use serde_json::{Value, json};

use haas::{
    database::{
        EntryType, EventId, HarnessEndpoint, Keyed, ModelCaller, NewEntry, NewThread, Target,
        ThreadId, ThreadMetadata, Usage, WorkspaceId,
    },
    file_store::ObjectKey,
    harness::HarnessType,
    workspace::qemu::{Base, Recipe},
};
use shared::request;
use support::{Server, harness_writes};

#[tokio::test]
async fn a_client_answers_a_model_call_and_follows_the_thread() -> Result<()> {
    let server = Server::start().await?;
    let workspace = server.create_workspace(json!({})).await?;
    let thread = server.create_thread(workspace, json!([])).await?;
    let message = server
        .post(
            &format!("/threads/{thread}/messages"),
            json!({ "text": "Say hi" }),
        )
        .await?;
    assert_eq!(message.0, 201);

    let log = server.log(thread, 0).await?;
    assert_eq!(log["rows"].as_array().unwrap().len(), 1);
    assert_eq!(
        log["rows"][0]["data"],
        json!({ "type": "user_message", "text": "Say hi" })
    );
    let next = log["next"].as_i64().unwrap();

    let mut socket = server.subscribe(&[workspace]).await?;
    let ids = harness_writes(
        &server.database,
        ThreadId(thread),
        vec![request(
            Target::Model,
            json!({ "type": "model", "body": {} }),
        )],
    )
    .await?;
    let delivered = socket.next_json().await?;
    assert_eq!(
        delivered,
        json!({
            "type": "request",
            "workspace_id": workspace,
            "thread_id": thread,
            "request_id": ids[0].0,
            "target": "model",
            "data": { "type": "model", "body": {} },
        })
    );

    let answer = json!({ "type": "model", "events": [{ "type": "response.completed" }] });
    socket
        .send_json(json!({
            "type": "answer",
            "thread_id": thread,
            "request_id": ids[0].0,
            "data": answer,
        }))
        .await?;
    assert_eq!(
        socket.next_json().await?,
        json!({ "type": "accepted", "thread_id": thread, "request_id": ids[0].0 })
    );

    let log = server.log(thread, next).await?;
    let rows = log["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["type"], "response");
    assert_eq!(rows[1]["responds_to"], ids[0].0);
    assert_eq!(rows[1]["data"], answer);
    let stored = server
        .database
        .read_log(ThreadId(thread), ids[0], 10)
        .await?;
    assert_eq!(stored[0].entry_type, EntryType::Response);
    assert_eq!(stored[0].responds_to, Some(ids[0]));
    socket.expect_silence().await?;

    Ok(())
}

#[tokio::test]
async fn a_proprietary_thread_is_refused_on_a_workspace_that_holds_model_calls_back() -> Result<()>
{
    let server = Server::start().await?;
    let workspace = server
        .create_workspace(json!({ "consistency": { "model": true } }))
        .await?;

    let (status, body) = server
        .post(
            "/threads",
            json!({
                "workspace_id": workspace,
                "harness": "codex",
                "tools": [],
                "metadata": {
                    "model": "gpt-6",
                    "model_calls": { "harness": { "endpoint": "proprietary" } },
                },
            }),
        )
        .await?;

    assert_eq!(status, 409);
    assert_eq!(
        body["error"],
        "The workspace's model consistency can't hold for proprietary model calls"
    );

    Ok(())
}

#[tokio::test]
async fn a_workspace_stores_its_archive_and_a_repeated_key_creates_nothing() -> Result<()> {
    let server = Server::start().await?;
    let config = json!({
        "consistency": { "model": true },
        "idempotency_key": "repo",
        "setup": "apk add python3",
        "network": {
            "allow": ["PyPI.org.", "files.pythonhosted.org"],
            "deny": ["files.pythonhosted.org"],
            "routes": ["10.0.0.5:22"],
        },
        "resources": { "cpus": 64, "gpu": { "kind": "nvidia-l4", "count": 2 } },
        "image": { "base": "ubuntu-26.04", "packages": ["jq"] },
    });
    let (status, body) = server
        .post_workspace(config.clone(), Some(b"archive bytes"))
        .await?;
    assert_eq!(status, 201, "{body}");
    let id = body["workspace_id"].as_i64().unwrap();

    let record = server.database.workspace(WorkspaceId(id)).await?.unwrap();
    assert!(record.consistency.model);
    assert!(!record.consistency.workspace);
    assert_eq!(record.setup.as_deref(), Some("apk add python3"));
    assert_eq!(
        serde_json::to_value(&record.device_config)?,
        json!({
            "resources": { "cpus": 64, "memory_mib": 4096 },
            "gpu": { "kind": "nvidia-l4", "count": 2 },
            "capabilities": {
                "network": {
                    "allow": ["files.pythonhosted.org", "pypi.org"],
                    "deny": ["files.pythonhosted.org"],
                    "routes": ["10.0.0.5:22"],
                },
                "hibernation": {},
                "codex_exec_server": {},
            },
        })
    );
    assert_eq!(
        record.image,
        Some(Recipe {
            base: Base::Ubuntu2604,
            packages: vec!["jq".into()],
            script: None,
        })
    );
    let pointer = ObjectKey::new(record.artifact_pointer.unwrap())?;
    assert!(pointer.as_str().starts_with("archives/"), "{pointer}");
    assert_eq!(
        &server.file_store.get_bytes(&pointer).await?[..],
        b"archive bytes"
    );

    let (status, body) = server.post_workspace(config, Some(b"again")).await?;
    assert_eq!((status, body["workspace_id"].as_i64()), (200, Some(id)));
    let archives = ObjectKey::new("archives")?;
    assert_eq!(
        server.file_store.list(&archives).await?,
        [pointer],
        "the repeated upload is deleted"
    );

    // A malformed config is refused before anything is stored; the workspaces module's unit
    // tests cover which configs are malformed.
    let (status, _) = server
        .post_workspace(json!({ "unknown": 1 }), Some(b"bad"))
        .await?;
    assert_eq!(status, 400);
    assert_eq!(server.file_store.list(&archives).await?.len(), 1);

    Ok(())
}

#[tokio::test]
async fn a_thread_checks_its_tools_and_workspace_and_a_repeated_key_creates_nothing() -> Result<()>
{
    let server = Server::start().await?;
    let workspace = server.create_workspace(json!({})).await?;
    let tool = json!({
        "name": "lookup",
        "description": "Read a ticket",
        "parameters": { "type": "object" },
    });
    let body = |tools: Value, workspace: i64| {
        json!({
            "workspace_id": workspace,
            "harness": "codex",
            "tools": tools,
            "metadata": { "model": "gpt-5" },
            "idempotency_key": "main",
        })
    };

    let (status, _) = server
        .post("/threads", body(json!([tool, tool]), workspace))
        .await?;
    assert_eq!(status, 400, "tool names are unique");
    let mut no_model = body(json!([tool]), workspace);
    no_model["metadata"] = json!({});
    let (status, _) = server.post("/threads", no_model).await?;
    assert_eq!(status, 400, "a thread needs a model");
    let mut nested = body(json!([tool]), workspace);
    nested["metadata"]["depth"] = json!(1);
    let (status, _) = server.post("/threads", nested).await?;
    assert_eq!(status, 400, "only a child the harness started nests");
    let (status, _) = server.post("/threads", body(json!([tool]), 999)).await?;
    assert_eq!(status, 404);

    let (status, created) = server
        .post("/threads", body(json!([tool]), workspace))
        .await?;
    assert_eq!(status, 201);
    let (status, repeated) = server
        .post("/threads", body(json!([tool]), workspace))
        .await?;
    assert_eq!((status, &repeated), (200, &created));
    let record = server
        .database
        .thread(ThreadId(created["thread_id"].as_i64().unwrap()))
        .await?
        .unwrap();
    assert_eq!(record.harness, HarnessType::Codex);
    assert_eq!(record.available_tools, json!([tool]));
    assert_eq!(record.parent_thread_id, None);

    Ok(())
}

#[tokio::test]
async fn messages_and_interrupts_are_responses_and_deleting_is_idempotent() -> Result<()> {
    let server = Server::start().await?;
    let workspace = server.create_workspace(json!({})).await?;
    let thread = server.create_thread(workspace, json!([])).await?;

    let (status, _) = server
        .post(
            &format!("/threads/{thread}/messages"),
            json!({ "text": "hi", "idempotency_key": "send-1" }),
        )
        .await?;
    assert_eq!(status, 201);
    let (status, _) = server
        .post(&format!("/threads/{thread}/interrupt"), json!({}))
        .await?;
    assert_eq!(status, 201);
    let (status, _) = server
        .post(&format!("/threads/{thread}/messages"), json!({}))
        .await?;
    assert_eq!(status, 400, "a message needs text");
    let (status, _) = server
        .post("/threads/999/messages", json!({ "text": "hi" }))
        .await?;
    assert_eq!(status, 404);

    let log = server.log(thread, 0).await?;
    let data = log["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["type"].clone(), row["data"].clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        data,
        [
            (
                json!("response"),
                json!({ "type": "user_message", "text": "hi", "idempotency_key": "send-1" })
            ),
            (json!("response"), json!({ "type": "interrupt" })),
        ]
    );

    let other = server.create_thread(workspace, json!([])).await?;
    assert_eq!(server.delete(&format!("/threads/{thread}")).await?, 204);
    assert_eq!(server.delete(&format!("/threads/{thread}")).await?, 204);
    assert_eq!(server.delete("/threads/999").await?, 404);
    let (status, _) = server
        .post(
            &format!("/threads/{thread}/messages"),
            json!({ "text": "hi" }),
        )
        .await?;
    assert_eq!(status, 409);

    assert_eq!(
        server.delete(&format!("/workspaces/{workspace}")).await?,
        204
    );
    assert_eq!(
        server.delete(&format!("/workspaces/{workspace}")).await?,
        204
    );
    assert!(
        !server
            .database
            .thread(ThreadId(other))
            .await?
            .unwrap()
            .alive
    );
    let (status, _) = server
        .post(
            "/threads",
            json!({
                "workspace_id": workspace,
                "harness": "hermes",
                "tools": [],
                "metadata": { "model": "gpt-5" },
            }),
        )
        .await?;
    assert_eq!(status, 409, "a dead workspace takes no threads");

    Ok(())
}

#[tokio::test]
async fn only_model_and_client_requests_are_delivered_and_answers_are_checked() -> Result<()> {
    let server = Server::start().await?;
    let workspace = server.create_workspace(json!({})).await?;
    let thread = server.create_thread(workspace, json!([])).await?;
    server
        .post(
            &format!("/threads/{thread}/messages"),
            json!({ "text": "go" }),
        )
        .await?;
    let ids = harness_writes(
        &server.database,
        ThreadId(thread),
        vec![
            request(
                Target::Workspace,
                json!({
                    "type": "workspace",
                    "tool": "shell",
                    "argv": ["ls"],
                    "workdir": "/",
                    "after_exit": "kill_group",
                }),
            ),
            request(
                Target::Client,
                json!({ "type": "client", "name": "open", "arguments": {} }),
            ),
        ],
    )
    .await?;

    let mut socket = server.subscribe(&[workspace]).await?;
    let delivered = socket.next_json().await?;
    assert_eq!(
        (delivered["request_id"].clone(), delivered["target"].clone()),
        (json!(ids[1].0), json!("client"))
    );
    socket.expect_silence().await?;

    let answer = |request: EventId, data: Value| {
        json!({
            "type": "answer",
            "thread_id": thread,
            "request_id": request.0,
            "data": data,
        })
    };
    let rejected = |request: EventId, reason: &str| {
        json!({
            "type": "rejected",
            "thread_id": thread,
            "request_id": request.0,
            "reason": reason,
        })
    };
    let output = json!({ "type": "client", "output": "opened" });

    socket
        .send_json(answer(ids[1], json!({ "type": "model", "events": [] })))
        .await?;
    assert_eq!(socket.next_json().await?, rejected(ids[1], "invalid"));
    socket.send_json(answer(ids[0], output.clone())).await?;
    assert_eq!(
        socket.next_json().await?,
        rejected(ids[0], "invalid"),
        "workspace requests aren't the client's"
    );
    socket
        .send_json(answer(EventId(99), output.clone()))
        .await?;
    assert_eq!(
        socket.next_json().await?,
        rejected(EventId(99), "not_pending")
    );

    socket.send_json(answer(ids[1], output.clone())).await?;
    assert_eq!(
        socket.next_json().await?,
        json!({ "type": "accepted", "thread_id": thread, "request_id": ids[1].0 })
    );
    socket.send_json(answer(ids[1], output.clone())).await?;
    assert_eq!(socket.next_json().await?, rejected(ids[1], "not_pending"));
    let stored = server
        .database
        .read_log(ThreadId(thread), EventId(0), 100)
        .await?;
    let response = stored
        .iter()
        .find(|row| row.responds_to == Some(ids[1]))
        .unwrap();
    assert_eq!(response.data, output);
    socket.expect_silence().await?;

    Ok(())
}

#[tokio::test]
async fn a_thread_whose_harness_calls_the_model_gets_only_its_client_requests_offered() -> Result<()>
{
    let server = Server::start().await?;
    let workspace = server.create_workspace(json!({})).await?;
    let (status, body) = server
        .post(
            "/threads",
            json!({
                "workspace_id": workspace,
                "harness": "codex",
                "tools": [],
                "metadata": {
                    "model": "gpt-5",
                    "model_calls": { "harness": { "endpoint": "standard" } },
                },
            }),
        )
        .await?;
    assert_eq!(status, 201, "{body}");
    let thread = ThreadId(body["thread_id"].as_i64().unwrap());
    assert_eq!(
        server
            .database
            .thread(thread)
            .await?
            .unwrap()
            .metadata
            .model_calls,
        ModelCaller::Harness {
            endpoint: HarnessEndpoint::Standard
        }
    );
    server
        .post(
            &format!("/threads/{}/messages", thread.0),
            json!({ "text": "go" }),
        )
        .await?;
    let ids = harness_writes(
        &server.database,
        thread,
        vec![
            request(Target::Model, json!({ "type": "model", "body": {} })),
            request(
                Target::Client,
                json!({ "type": "client", "name": "open", "arguments": {} }),
            ),
        ],
    )
    .await?;

    let mut socket = server.subscribe(&[workspace]).await?;
    let delivered = socket.next_json().await?;
    assert_eq!(
        (delivered["request_id"].clone(), delivered["target"].clone()),
        (json!(ids[1].0), json!("client"))
    );
    socket.expect_silence().await?;

    Ok(())
}

#[tokio::test]
async fn a_subagent_thread_is_covered_by_its_workspace_subscription() -> Result<()> {
    let server = Server::start().await?;
    let workspace = server.create_workspace(json!({})).await?;
    let parent = server.create_thread(workspace, json!([])).await?;
    server
        .post(
            &format!("/threads/{parent}/messages"),
            json!({ "text": "go" }),
        )
        .await?;
    let mut socket = server.subscribe(&[workspace]).await?;

    let child = NewThread {
        parent_thread_id: Some(ThreadId(parent)),
        workspace_id: WorkspaceId(workspace),
        harness: HarnessType::Codex,
        system_prompt: None,
        available_tools: json!([]),
        metadata: ThreadMetadata {
            model: "gpt-5".into(),
            name: None,
            agent: None,
            reasoning_effort: None,
            depth: 0,
            model_calls: ModelCaller::Client,
        },
    };
    let Some(Keyed::Created(child)) = server.database.create_thread(&child, None).await? else {
        unreachable!("the workspace is alive");
    };
    // The parent's harness consumes its message; a message gives the child's harness something
    // to claim it for.
    harness_writes(&server.database, ThreadId(parent), Vec::new()).await?;
    server
        .database
        .append_response(
            child,
            None,
            &json!({ "type": "user_message", "text": "look" }),
        )
        .await?;
    let ids = harness_writes(
        &server.database,
        child,
        vec![request(
            Target::Model,
            json!({ "type": "model", "body": {} }),
        )],
    )
    .await?;

    let delivered = socket.next_json().await?;
    assert_eq!(delivered["thread_id"], child.0);
    assert_eq!(delivered["request_id"], ids[0].0);

    Ok(())
}

#[tokio::test]
async fn rolled_back_interrupted_and_ended_requests_are_withdrawn() -> Result<()> {
    let server = Server::start().await?;
    let workspace = server.create_workspace(json!({})).await?;
    let thread = server.create_thread(workspace, json!([])).await?;
    let tool = || {
        request(
            Target::Client,
            json!({ "type": "client", "name": "open", "arguments": {} }),
        )
    };
    let send = |text: &'static str| {
        let server = server.clone();
        async move {
            server
                .post(
                    &format!("/threads/{thread}/messages"),
                    json!({ "text": text }),
                )
                .await
        }
    };
    let mut socket = server.subscribe(&[workspace]).await?;

    // A rollback of the speculative workspace answer it followed deletes the request.
    send("one").await?;
    harness_writes(
        &server.database,
        ThreadId(thread),
        vec![request(
            Target::Workspace,
            json!({ "type": "workspace", "tool": "metadata" }),
        )],
    )
    .await?;
    let lease = server
        .database
        .claim_workspace("workspace", Duration::from_secs(30), |_| true)
        .await?
        .unwrap();
    let event = lease.next_event().await?.unwrap();
    let speculative = lease
        .respond(
            &event,
            &json!({ "type": "workspace", "error": "none" }),
            None,
            None,
            &Usage::default(),
        )
        .await?
        .unwrap();
    let rolled_back = harness_writes(&server.database, ThreadId(thread), vec![tool()]).await?[0];
    assert_eq!(socket.next_json().await?["request_id"], rolled_back.0);
    assert!(lease.rollback(&Usage::default()).await?);
    assert_eq!(
        socket.next_json().await?,
        json!({ "type": "withdrawn", "thread_id": thread, "request_id": rolled_back.0 })
    );
    let marker = server.log(thread, rolled_back.0).await?;
    assert_eq!(marker["rows"][0]["type"], "rollback");
    assert_eq!(marker["rows"][0]["data"], json!({ "from": speculative.0 }));

    // An interrupt closes the turn's open requests at once, before the harness sees it.
    send("two").await?;
    let interrupted =
        harness_writes(&server.database, ThreadId(thread), vec![tool(), tool()]).await?;
    assert_eq!(socket.next_json().await?["request_id"], interrupted[0].0);
    assert_eq!(socket.next_json().await?["request_id"], interrupted[1].0);
    server
        .post(&format!("/threads/{thread}/interrupt"), json!({}))
        .await?;
    let mut withdrawn = vec![socket.next_json().await?, socket.next_json().await?];
    withdrawn.sort_by_key(|message| message["request_id"].as_i64());
    assert_eq!(
        withdrawn,
        interrupted
            .iter()
            .map(|request| json!({
                "type": "withdrawn", "thread_id": thread, "request_id": request.0,
            }))
            .collect::<Vec<_>>()
    );
    socket
        .send_json(json!({
            "type": "answer",
            "thread_id": thread,
            "request_id": interrupted[0].0,
            "data": { "type": "client", "output": "late" },
        }))
        .await?;
    assert_eq!(
        socket.next_json().await?,
        json!({
            "type": "rejected",
            "thread_id": thread,
            "request_id": interrupted[0].0,
            "reason": "not_pending",
        })
    );

    // A turn end closes the requests before it, so they're never delivered.
    harness_writes(
        &server.database,
        ThreadId(thread),
        vec![
            tool(),
            NewEntry::Log {
                data: json!({
                    "event": {
                        "type": "turn_finished",
                        "outcome": { "type": "interrupted", "reason": null },
                    },
                }),
                harness_time: None,
            },
        ],
    )
    .await?;
    socket.expect_silence().await?;

    Ok(())
}

#[tokio::test]
async fn the_newest_subscriber_takes_the_workspace_even_through_another_process() -> Result<()> {
    let server = Server::start().await?;
    let workspace = server.create_workspace(json!({})).await?;
    let thread = server.create_thread(workspace, json!([])).await?;
    server
        .post(
            &format!("/threads/{thread}/messages"),
            json!({ "text": "go" }),
        )
        .await?;
    let ids = harness_writes(
        &server.database,
        ThreadId(thread),
        vec![request(
            Target::Model,
            json!({ "type": "model", "body": {} }),
        )],
    )
    .await?;

    let mut first = server.subscribe(&[workspace]).await?;
    assert_eq!(first.next_json().await?["request_id"], ids[0].0);
    let other = server.another().await?;
    let mut second = other.subscribe(&[workspace]).await?;
    assert_eq!(first.next_close().await?, Some(4000));
    assert_eq!(
        second.next_json().await?["request_id"],
        ids[0].0,
        "the unanswered request goes to the new owner"
    );

    let mut refused = server.connect().await?;
    refused
        .send_json(json!({ "type": "subscribe", "workspaces": [999] }))
        .await?;
    assert_eq!(
        refused.next_json().await?,
        json!({ "type": "error", "message": "A workspace is missing or dead" })
    );

    Ok(())
}
