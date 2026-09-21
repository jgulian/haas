use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::{Json, Router, http::HeaderMap, routing::post};
use haas::harness::HarnessType;
use haas::{
    database::{
        Database, SessionRecord, SqliteStore, ThreadRecord, ThreadStatus, WorkspaceRecord,
        WorkspaceState,
    },
    harness::{
        Event, HarnessManager, TurnOutcome,
        opencode::{OpenCode, OpenCodeConfig, api},
    },
    session::SessionManager,
    tools::{ToolOutput, WorkspaceOperation},
    workspace::{WorkspaceManager, WorkspaceMetadata},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct RecordingWorkspace {
    calls: Mutex<Vec<(String, WorkspaceOperation)>>,
    metadata: Mutex<Vec<String>>,
}

#[async_trait]
impl WorkspaceManager for RecordingWorkspace {
    type Data = String;

    async fn create_workspace(&self, id: String) -> Result<WorkspaceRecord> {
        Ok(WorkspaceRecord {
            id,
            state: WorkspaceState::Live,
        })
    }

    async fn execute(&self, id: &str, operation: WorkspaceOperation) -> Result<ToolOutput> {
        self.calls
            .lock()
            .unwrap()
            .push((id.into(), operation.clone()));
        if matches!(&operation, WorkspaceOperation::ReadFile(read) if read.path == Path::new("/fail"))
        {
            anyhow::bail!("injected workspace failure");
        }
        Ok(ToolOutput {
            output: format!("Result from {id}"),
            exit_code: if matches!(operation, WorkspaceOperation::Shell(_)) {
                Some(7)
            } else {
                None
            },
        })
    }

    async fn metadata(&self, id: &str) -> Result<WorkspaceMetadata> {
        self.metadata.lock().unwrap().push(id.into());
        Ok(WorkspaceMetadata {
            directory: "/workspace".into(),
            worktree: "/workspace".into(),
            is_git_repo: false,
            platform: "linux".into(),
            date: "2026-09-15".into(),
        })
    }

    async fn close_workspace(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

async fn session(database: &Database, id: &str) -> Result<haas::database::Session> {
    database
        .create_workspace(WorkspaceRecord {
            id: id.into(),
            state: WorkspaceState::Live,
        })
        .await?;
    database
        .create_session(SessionRecord {
            workspace_id: id.into(),
            first_thread: ThreadRecord {
                parent_thread_id: None,
                harness_type: HarnessType::OpenCode,
                harness_thread_id: format!("native-{id}"),
            },
        })
        .await
}

fn request(session: &str, tool: &str, args: Value) -> Value {
    json!({"session_id":session,"message_id":"message","call_id":"call","origin":{"type":"local"},"tool":tool,"args":args})
}

#[tokio::test]
async fn callbacks_route_translate_and_reject_unsupported_calls() -> Result<()> {
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    let a = session(&database, "a").await?;
    let b = session(&database, "b").await?;
    let workspaces = Arc::new(RecordingWorkspace::default());
    let server = Server::new(api::router(
        database.clone(),
        workspaces.clone(),
        Arc::new(SessionManager::new(
            database.clone(),
            HashMap::new(),
            workspaces.clone(),
        )),
    ))
    .await?;
    let client = reqwest::Client::new();
    let tools = format!("{}/internal/tools", server.url());
    let (read, bash) = tokio::try_join!(
        client.post(&tools).json(&request(a.id(), "read", json!({"filePath":"/workspace/file","offset":3,"limit":5}))).send(),
        client.post(&tools).json(&request(b.id(), "bash", json!({"command":"exit 7","timeout":1500,"workdir":"/workspace/sub","description":"demo"}))).send(),
    )?;
    assert_eq!(read.status(), 200);
    assert_eq!(read.json::<Value>().await?["output"], "Result from a");
    let bash = bash.error_for_status()?.json::<Value>().await?;
    assert_eq!(bash["metadata"]["exit_code"], 7);
    let write = client
        .post(&tools)
        .json(&request(
            a.id(),
            "write",
            json!({"filePath":"/workspace/out","content":"hello"}),
        ))
        .send()
        .await?;
    assert_eq!(write.status(), 200);
    {
        let calls = workspaces.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls.iter().any(|(id, tool)| matches!(tool,WorkspaceOperation::ReadFile(read) if id=="a" && read.options.offset==haas::tools::FileOffset::Start(2) && read.options.limit==Some(5))));
        assert!(calls.iter().any(|(id, tool)| matches!(tool,WorkspaceOperation::Shell(shell) if id=="b" && shell.options.timeout==Some(Duration::from_millis(1500)) && shell.options.cwd.as_deref()==Some(Path::new("/workspace/sub")))));
        assert!(calls.iter().any(|(id, tool)| matches!(tool,WorkspaceOperation::WriteFile(write) if id=="a" && write.content=="hello" && write.options.create_parents && !write.options.append)));
    }
    let native = request(a.id(), "todowrite", json!({"todos": []}));
    client
        .post(&tools)
        .json(&native)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(workspaces.calls.lock().unwrap().len(), 3);

    let task = client
        .post(&tools)
        .json(&request(
            a.id(),
            "task",
            json!({"description":"Explore files", "prompt":"List the files", "subagent_type":"explore", "system_prompt":"Explore the code", "model":"test/parent"}),
        ))
        .send()
        .await?;
    assert_eq!(task.status(), 400);
    assert_eq!(
        task.json::<Value>().await?["error"],
        "Parent thread ID is required"
    );
    for model in ["large", "small", "", "provider/", "/model"] {
        let invalid = client
            .post(&tools)
            .json(&request(
                a.id(),
                "task",
                json!({"prompt":"Explore", "model":model}),
            ))
            .send()
            .await?;
        assert_eq!(invalid.status(), 400);
        assert_eq!(
            invalid.json::<Value>().await?["error"],
            "Expected provider/model"
        );
    }
    assert_eq!(workspaces.calls.lock().unwrap().len(), 3);

    let metadata = client
        .post(format!("{}/internal/metadata", server.url()))
        .json(&json!({"session_id":b.id(),"metadata":{}}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(metadata["directory"], "/workspace");
    assert_eq!(workspaces.metadata.lock().unwrap().as_slice(), ["b"]);

    let mut mcp = request(a.id(), "read", json!({"filePath":"/workspace/file"}));
    mcp["origin"] = json!({"type":"mcp","server":"mcp","tool":"read"});
    for (body, status) in [
        (mcp, 501),
        (request(a.id(), "edit", json!({})), 501),
        (request(a.id(), "glob", json!({})), 501),
        (request(a.id(), "grep", json!({})), 501),
        (request(a.id(), "apply_patch", json!({})), 501),
        (request(a.id(), "webfetch", json!({})), 501),
        (request(a.id(), "lsp", json!({})), 501),
        (request(a.id(), "read", json!({})), 400),
        (request("missing", "read", json!({"filePath":"file"})), 502),
        (request(a.id(), "read", json!({"filePath":"/fail"})), 502),
    ] {
        assert_eq!(
            client.post(&tools).json(&body).send().await?.status(),
            status
        );
    }
    let count = workspaces.calls.lock().unwrap().len();
    database
        .workspace("a")
        .await?
        .unwrap()
        .set_state(WorkspaceState::Swapped {
            path: "snapshot".into(),
        })
        .await?;
    assert_eq!(
        client
            .post(&tools)
            .json(&request(a.id(), "read", json!({"filePath":"file"})))
            .send()
            .await?
            .status(),
        502
    );
    for thread in b.threads().await? {
        thread.set_status(ThreadStatus::Inactive).await?;
    }
    assert_eq!(
        client
            .post(&tools)
            .json(&request(b.id(), "read", json!({"filePath":"file"})))
            .send()
            .await?
            .status(),
        502
    );
    assert_eq!(workspaces.calls.lock().unwrap().len(), count);
    Ok(())
}

#[tokio::test]
#[ignore = "requires patched .haas/bin/opencode and .haas/build/plugin.js; no paid model calls"]
async fn real_opencode_tool_reaches_workspace_manager() -> Result<()> {
    async fn completion(
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> impl axum::response::IntoResponse {
        let auxiliary = headers
            .get("x-haas-agent")
            .is_some_and(|agent| agent != "build");
        let has_result = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["role"] == "tool");
        if has_result {
            assert!(
                body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| message["role"] == "tool"
                        && message["content"]
                            .to_string()
                            .contains("Result from workspace")),
                "The model must receive the workspace result"
            );
        }
        let delta = if auxiliary || has_result {
            json!({"content":"Finished reading"})
        } else {
            json!({"tool_calls":[{"index":0,"id":"call_read","type":"function","function":{"name":"read","arguments":"{\"filePath\":\"/workspace/hello.txt\",\"offset\":2,\"limit\":3}"}}]})
        };
        let finish = if auxiliary || has_result {
            "stop"
        } else {
            "tool_calls"
        };
        let chunks = [
            json!({"id":"response","object":"chat.completion.chunk","model":"mock","choices":[{"index":0,"delta":delta,"finish_reason":null}]}),
            json!({"id":"response","object":"chat.completion.chunk","model":"mock","choices":[{"index":0,"delta":{},"finish_reason":finish}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}),
        ];
        let output = chunks
            .iter()
            .map(|chunk| format!("data: {chunk}\n\n"))
            .collect::<String>()
            + "data: [DONE]\n\n";
        ([("content-type", "text/event-stream")], output)
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let provider = format!("http://{}/v1", listener.local_addr()?);
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route("/v1/chat/completions", post(completion)),
        )
        .await
        .unwrap();
    });
    // Abort the fake model even if an assertion or request fails.
    struct Guard(tokio::task::JoinHandle<()>);

    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _server = Guard(server);
    let directory = tempfile::tempdir()?;
    std::fs::write(
        directory.path().join("opencode.json"),
        serde_json::to_vec(
            &json!({"autoupdate":false,"share":"disabled","model":"mock/mock","small_model":"mock/mock","provider":{"mock":{"npm":"@ai-sdk/openai-compatible","name":"mock","options":{"baseURL":provider,"apiKey":"mock"},"models":{"mock":{"name":"mock","limit":{"context":32000,"output":1000}}}}}}),
        )?,
    )?;
    let database = Database::new(Arc::new(SqliteStore::open(":memory:").await?));
    database
        .create_workspace(WorkspaceRecord {
            id: "workspace".into(),
            state: WorkspaceState::Live,
        })
        .await?;

    let workspaces = Arc::new(RecordingWorkspace::default());
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let service_url = format!("http://{}", listener.local_addr()?);
    let mut app = Router::new().route("/outer", axum::routing::get(|| async { "outer route" }));
    let harness = OpenCode::new(OpenCodeConfig {
        binary: root.join(".haas/bin/opencode"),
        directory: directory.path().to_owned(),
        plugin: root.join(".haas/build/plugin.js"),
        service_url: service_url.parse()?,
    })
    .await?;
    let manager = Arc::new(SessionManager::new(
        database.clone(),
        HashMap::from([(
            HarnessType::OpenCode,
            Box::new(harness) as Box<dyn HarnessManager>,
        )]),
        workspaces.clone(),
    ));
    app = app.merge(api::router(
        database.clone(),
        workspaces.clone(),
        manager.clone(),
    ));
    let shared_server = Guard(tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    }));
    assert_eq!(
        reqwest::get(format!("{service_url}/outer"))
            .await?
            .text()
            .await?,
        "outer route"
    );
    let created = manager
        .start_session(HarnessType::OpenCode, "workspace".into())
        .await?;
    let thread = database
        .session(&created.session_id)
        .await?
        .unwrap()
        .threads()
        .await?
        .remove(0);
    let mut events = manager.listen(thread.id(), 0).await?;
    manager
        .send(thread.id(), "Read /workspace/hello.txt")
        .await?;
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let batch = events.recv().await.context("Stream ended")??;
            for event in batch.events {
                match event {
                    Event::TurnFinished {
                        outcome: TurnOutcome::Completed,
                        ..
                    } => return Ok::<_, anyhow::Error>(()),
                    Event::TurnFinished {
                        outcome: TurnOutcome::Failed { message },
                        ..
                    } => anyhow::bail!(message),
                    _ => {}
                }
            }
        }
    })
    .await??;
    {
        let calls = workspaces.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "workspace");
        assert!(
            matches!(&calls[0].1,WorkspaceOperation::ReadFile(read) if read.path==Path::new("/workspace/hello.txt") && read.options.offset==haas::tools::FileOffset::Start(1) && read.options.limit==Some(3))
        );
    }
    assert!(!workspaces.metadata.lock().unwrap().is_empty());
    manager.stop_session(&created.session_id).await?;
    drop(manager);
    assert_eq!(
        reqwest::get(format!("{service_url}/outer")).await?.status(),
        200
    );
    drop(shared_server);
    Ok(())
}

/// The test's outer layer owns its listener, just like main.
struct Server {
    url: String,
    task: tokio::task::JoinHandle<()>,
}

impl Server {
    async fn new(app: axum::Router) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Ok(Self { url, task })
    }

    fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
