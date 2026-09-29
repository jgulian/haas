#[path = "support/server.rs"]
mod server;

#[path = "support/unavailable_harness.rs"]
mod unavailable_harness;

#[path = "support/inspect.rs"]
mod inspect;

use anyhow::{Context, Result};
use async_trait::async_trait;
use haas::{
    database::{
        Database, SessionRecord, SqliteStore, Thread, ThreadRecord, WorkspaceRecord, WorkspaceState,
    },
    harness::{
        Event, HarnessType, ToolInvocationOutcome, ToolInvocationPreparation, WorkspaceCall,
        opencode_router,
    },
    session::{ClientTool, Consistency, SessionManager, router as session_router},
    tools::{ToolOutput, WorkspaceOperation, analyze},
    vm::{CheckpointKind, CheckpointSlot},
    workspace::{
        WorkspaceData, WorkspaceHint, WorkspaceManager, WorkspaceMetadata, WorkspaceRequest,
    },
};
use serde_json::{Value, json};
use server::Server;
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use unavailable_harness::UnavailableHarness;

struct RecordingWorkspace {
    calls: Mutex<Vec<(String, WorkspaceOperation)>>,
    metadata: Mutex<Vec<String>>,
    threads: Vec<Thread>,
    database: Database,
}

#[async_trait]
impl WorkspaceManager for RecordingWorkspace {
    async fn create_workspace(&self, data: WorkspaceData) -> Result<WorkspaceRecord> {
        Ok(WorkspaceRecord {
            id: data.archive.display().to_string(),
            state: WorkspaceState::Live,
        })
    }

    async fn hint(&self, _: &str, _: WorkspaceHint) -> Result<()> {
        Ok(())
    }

    async fn execute(&self, id: &str, request: WorkspaceRequest) -> Result<ToolOutput> {
        let invocation_id = &request.invocation_id;
        let mut found = false;
        for thread in &self.threads {
            let records = thread.events(0, 10_000).await?;
            for record in &records {
                if &format!("{}/{}", thread.id(), record.cursor) != invocation_id {
                    continue;
                }
                let Some(Event::ToolRequested {
                    call_id,
                    preparation: Some(_),
                    ..
                }) = &record.event
                else {
                    panic!("Invocation must link to a prepared tool request");
                };
                assert!(
                    !records.iter().any(|later| matches!(&later.event, Some(Event::ToolFinished { call_id: finished, .. }) if finished == call_id)),
                    "Invocation must not complete before execution"
                );
                found = true;
            }
        }
        assert!(
            found,
            "Invocation must be durable before workspace dispatch"
        );
        let operation = request.operation;
        self.database
            .workspace(id)
            .await?
            .context("Workspace missing")?
            .append_tool_call(
                operation.clone(),
                analyze(&operation),
                invocation_id.clone(),
            )
            .await?;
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
            consistency: Consistency::Interactive,
            tools: Vec::new(),
            first_thread: ThreadRecord {
                parent_thread_id: None,
                harness_type: HarnessType::OpenCode,
                harness_thread_id: "native".into(),
            },
        })
        .await
}

fn request(session: &str, tool: &str, args: Value) -> Value {
    static NEXT_CALL: AtomicU64 = AtomicU64::new(1);
    json!({"session_id":session,"thread_id":"native","message_id":"message","call_id":format!("call-{}",NEXT_CALL.fetch_add(1, Ordering::Relaxed)),"origin":{"type":"local"},"tool":tool,"args":args})
}

#[tokio::test]
async fn callbacks_route_translate_and_reject_unsupported_calls() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let database_path = directory.path().join("callbacks.sqlite");
    let database = Database::new(SqliteStore::open(&database_path).await?);
    let a = session(&database, "a").await?;
    let mut b = session(&database, "b").await?;
    let workspaces = Arc::new(RecordingWorkspace {
        calls: Default::default(),
        metadata: Default::default(),
        threads: vec![a.threads().await?.remove(0), b.threads().await?.remove(0)],
        database: database.clone(),
    });
    let server = Server::start(opencode_router(
        database.clone(),
        workspaces.clone(),
        Arc::new(SessionManager::new(
            database.clone(),
            Box::new(UnavailableHarness),
            workspaces.clone(),
        )),
    ))
    .await?;
    let client = reqwest::Client::new();
    let contract: Value = serde_json::from_str(include_str!("fixtures/opencode-callbacks.json"))?;
    let tools = format!("{}/internal/tools", server.url);
    let (read, bash) = tokio::try_join!(
        client.post(&tools).json(&request(a.id(), "read", json!({"filePath":"/workspace/file","offset":3,"limit":5}))).send(),
        client.post(&tools).json(&request(b.id(), "bash", json!({"command":"exit 7","timeout":1500,"workdir":"/workspace/sub","description":"demo"}))).send(),
    )?;
    assert_eq!(read.status(), 200);
    assert_eq!(read.json::<Value>().await?, contract["read"]);
    let bash = bash.error_for_status()?.json::<Value>().await?;
    assert_eq!(bash, contract["shell"]);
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
    assert_eq!(write.json::<Value>().await?, contract["read"]);
    {
        let calls = workspaces.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls.iter().any(|(id, tool)| matches!(tool,WorkspaceOperation::ReadFile(read) if id=="a" && read.options.offset==haas::tools::FileOffset::Start(2) && read.options.limit==Some(5))));
        assert!(calls.iter().any(|(id, tool)| matches!(tool,WorkspaceOperation::Shell(shell) if id=="b" && shell.options.timeout==Some(Duration::from_millis(1500)) && shell.options.cwd.as_deref()==Some(Path::new("/workspace/sub")))));
        assert!(calls.iter().any(|(id, tool)| matches!(tool,WorkspaceOperation::WriteFile(write) if id=="a" && write.content=="hello" && write.options.create_parents && !write.options.append)));
    }
    let native = request(a.id(), "todowrite", json!({"todos": []}));
    let native = client
        .post(&tools)
        .json(&native)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(native, contract["passthrough"]);
    assert_eq!(workspaces.calls.lock().unwrap().len(), 3);

    // A subagent route is recorded even when harness creation fails.
    let task = client
        .post(&tools)
        .json(&request(
            a.id(),
            "task",
            json!({"description":"Explore files", "prompt":"List the files", "subagent_type":"explore", "system_prompt":"Explore the code", "model":"test/parent"}),
        ))
        .send()
        .await?;
    assert_eq!(task.status(), 502);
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

    let duplicate = request(a.id(), "todowrite", json!({"todos":[]}));
    client
        .post(&tools)
        .json(&duplicate)
        .send()
        .await?
        .error_for_status()?;
    let a_thread = a.threads().await?.remove(0);
    let before = tool_calls(&a_thread).await?.len();
    assert_eq!(
        client.post(&tools).json(&duplicate).send().await?.status(),
        502
    );
    assert_eq!(tool_calls(&a_thread).await?.len(), before);

    let metadata = client
        .post(format!("{}/internal/metadata", server.url))
        .json(&json!({"session_id":b.id(),"thread_id":"native"}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(metadata["environment"]["directory"], "/workspace");
    assert_eq!(metadata["tools"], json!([]));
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
    let failed = client
        .post(&tools)
        .json(&request(a.id(), "read", json!({"filePath":"/fail"})))
        .send()
        .await?;
    assert_eq!(failed.status(), 502);
    assert_eq!(failed.json::<Value>().await?, contract["failure"]);
    let count = workspaces.calls.lock().unwrap().len();
    database
        .workspace("a")
        .await?
        .unwrap()
        .commit_checkpoint(CheckpointSlot::One, CheckpointKind::Hibernate, 1, None)
        .await?;
    assert_eq!(
        client
            .post(&tools)
            .json(&request(a.id(), "read", json!({"filePath":"file"})))
            .send()
            .await?
            .status(),
        200
    );
    // Swapped is a residency state, not a session-admission failure. The manager
    // is responsible for restoring handled calls; passthrough uses the same
    // logically active session admission.
    assert_eq!(
        client
            .post(&tools)
            .json(&request(a.id(), "todowrite", json!({"todos":[]})))
            .send()
            .await?
            .status(),
        200
    );
    b.close().await?;
    assert_eq!(
        client
            .post(&tools)
            .json(&request(b.id(), "read", json!({"filePath":"file"})))
            .send()
            .await?
            .status(),
        502
    );
    assert_eq!(workspaces.calls.lock().unwrap().len(), count + 1);
    let calls = tool_calls(&a_thread).await?;
    let find =
        |predicate: &dyn Fn(&ToolCall) -> bool| calls.iter().find(|call| predicate(call)).unwrap();
    let read = find(&|call| call.tool == "read" && call.args["filePath"] == "/workspace/file");
    assert_eq!(
        read.args,
        json!({"filePath":"/workspace/file","offset":3,"limit":5})
    );
    assert!(matches!(
        read.preparation,
        Some(ToolInvocationPreparation::Workspace { .. })
    ));
    let linked = inspect::tool_calls(&database_path, "a")?;
    let number = linked
        .iter()
        .find(|call| call.invocation_id == format!("{}/{}", a_thread.id(), read.requested))
        .context("Read must be recorded on the workspace")?
        .number;
    assert_eq!(
        read.workspace_call,
        Some(WorkspaceCall {
            workspace_id: "a".into(),
            number
        })
    );
    let failed = find(&|call| call.args["filePath"] == "/fail");
    assert!(matches!(
        failed.outcome,
        ToolInvocationOutcome::Failed {
            http_status: 502,
            ..
        }
    ));
    assert!(failed.workspace_call.is_some());
    let todo = find(&|call| call.tool == "todowrite");
    let Some(ToolInvocationPreparation::Harness { metadata }) = &todo.preparation else {
        panic!("Native todo must retain harness execution metadata");
    };
    assert_eq!(metadata["session_id"], a.id());
    assert_eq!(metadata["thread_id"], "native");
    assert_eq!(metadata["call_id"], todo.call_id);
    assert_eq!(metadata["tool"], todo.tool);
    assert_eq!(metadata["origin"], todo.origin);
    assert_eq!(metadata["args"], todo.args);
    assert_eq!(
        todo.outcome,
        ToolInvocationOutcome::Completed {
            response: contract["passthrough"].clone()
        }
    );
    assert_eq!(todo.workspace_call, None);
    let unsupported = find(&|call| call.tool == "edit");
    assert_eq!(unsupported.preparation, None);
    assert!(matches!(
        unsupported.outcome,
        ToolInvocationOutcome::Failed {
            http_status: 501,
            ..
        }
    ));
    let task = find(&|call| call.tool == "task");
    assert_eq!(task.preparation, Some(ToolInvocationPreparation::Subagent));
    assert!(matches!(task.outcome, ToolInvocationOutcome::Failed { .. }));
    let mcp = find(&|call| call.origin["type"] == "mcp");
    assert_eq!(mcp.origin["server"], "mcp");
    Ok(())
}

#[tokio::test]
async fn client_tools_are_offered_to_the_root_thread_and_answered_by_the_client() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let database = Database::new(SqliteStore::open(directory.path().join("client.sqlite")).await?);
    database
        .create_workspace(WorkspaceRecord {
            id: "w".into(),
            state: WorkspaceState::Live,
        })
        .await?;
    let session = database
        .create_session(SessionRecord {
            workspace_id: "w".into(),
            consistency: Consistency::Interactive,
            tools: vec![ClientTool {
                name: "lookup".into(),
                description: "Find a record.".into(),
                parameters: r#"{"type":"object","properties":{"key":{"type":"string"}}}"#.into(),
            }],
            first_thread: ThreadRecord {
                parent_thread_id: None,
                harness_type: HarnessType::OpenCode,
                harness_thread_id: "native".into(),
            },
        })
        .await?;
    let root = session.threads().await?.remove(0);
    session
        .add_thread(ThreadRecord {
            parent_thread_id: Some(root.id().into()),
            harness_type: HarnessType::OpenCode,
            harness_thread_id: "child".into(),
        })
        .await?;
    let workspaces = Arc::new(RecordingWorkspace {
        calls: Default::default(),
        metadata: Default::default(),
        threads: vec![root.clone()],
        database: database.clone(),
    });
    let sessions = Arc::new(SessionManager::new(
        database.clone(),
        Box::new(UnavailableHarness),
        workspaces.clone(),
    ));
    let server = Server::start(
        opencode_router(database.clone(), workspaces.clone(), sessions.clone())
            .merge(session_router(sessions.clone(), 1024)),
    )
    .await?;
    let client = reqwest::Client::new();

    let tools = async |thread: &str| {
        let metadata = client
            .post(format!("{}/internal/metadata", server.url))
            .json(&json!({"session_id": session.id(), "thread_id": thread}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        anyhow::Ok(metadata["tools"].clone())
    };
    assert_eq!(
        tools("native").await?,
        json!([{
            "name": "lookup",
            "description": "Find a record.",
            "parameters": r#"{"type":"object","properties":{"key":{"type":"string"}}}"#,
        }])
    );
    assert_eq!(tools("child").await?, json!([]));

    let results = format!("{}/threads/{}/tool_results", server.url, root.id());
    for (call_id, answer, status, body) in [
        (
            "client-ok",
            json!({"output": "found"}),
            200,
            json!({"disposition": "handled", "result": {"output": "found", "metadata": {"exit_code": null}}}),
        ),
        (
            "client-err",
            json!({"error": "no such key"}),
            502,
            json!({"error": "Client tool failed: no such key"}),
        ),
    ] {
        let pending = start_client_call(&server.url, session.id(), &root, call_id).await?;
        assert_eq!(
            client
                .post(format!("{results}/{call_id}"))
                .json(&answer)
                .send()
                .await?
                .status(),
            204
        );
        let response = pending.await??;
        assert_eq!(response.status(), status);
        assert_eq!(response.json::<Value>().await?, body);
        assert_eq!(
            client
                .post(format!("{results}/{call_id}"))
                .json(&answer)
                .send()
                .await?
                .status(),
            404,
            "A finished call no longer accepts results"
        );
    }
    assert_eq!(
        client
            .post(format!("{results}/never-requested"))
            .json(&json!({"output": "x"}))
            .send()
            .await?
            .status(),
        404
    );
    assert_eq!(
        client
            .post(format!("{results}/never-requested"))
            .json(&json!({"output": "x", "error": "y"}))
            .send()
            .await?
            .status(),
        400
    );

    // A call OpenCode abandons, as on an aborted turn, is released rather than left waiting.
    let abandoned = start_client_call(&server.url, session.id(), &root, "client-abandoned").await?;
    abandoned.abort();
    wait_until_finished(&root, "client-abandoned").await?;
    // Stopping the session releases its pending calls, answering the harness.
    let stopped = start_client_call(&server.url, session.id(), &root, "client-stopped").await?;
    assert!(
        sessions.stop_session(session.id()).await.is_err(),
        "The harness is unavailable"
    );
    assert_eq!(stopped.await??.status(), 502);
    for call_id in ["client-abandoned", "client-stopped"] {
        assert_eq!(
            client
                .post(format!("{results}/{call_id}"))
                .json(&json!({"output": "late"}))
                .send()
                .await?
                .status(),
            404
        );
    }

    assert!(workspaces.calls.lock().unwrap().is_empty());
    let calls = tool_calls(&root).await?;
    assert_eq!(calls.len(), 4);
    for call in &calls {
        assert_eq!(call.tool, "lookup");
        assert_eq!(call.origin, json!({"type": "client"}));
        assert_eq!(call.preparation, Some(ToolInvocationPreparation::Client));
        assert_eq!(call.workspace_call, None);
    }
    assert!(matches!(
        &calls[0].outcome,
        ToolInvocationOutcome::Completed { response } if response["result"]["output"] == "found"
    ));
    assert!(matches!(
        &calls[1].outcome,
        ToolInvocationOutcome::Failed { http_status: 502, error } if error == "Client tool failed: no such key"
    ));
    assert!(matches!(
        &calls[2].outcome,
        ToolInvocationOutcome::Failed { error, .. } if error == "OpenCode abandoned the client tool call"
    ));
    assert!(matches!(
        &calls[3].outcome,
        ToolInvocationOutcome::Failed { error, .. } if error.contains("released without a result")
    ));
    Ok(())
}

/// Sends a client tool callback and waits until the call is announced in the log.
async fn start_client_call(
    url: &str,
    session_id: &str,
    thread: &Thread,
    call_id: &str,
) -> Result<tokio::task::JoinHandle<reqwest::Result<reqwest::Response>>> {
    let mut call = request(session_id, "lookup", json!({"key": "k"}));
    call["call_id"] = json!(call_id);
    call["origin"] = json!({"type": "client"});
    let pending = tokio::spawn(
        reqwest::Client::new()
            .post(format!("{url}/internal/tools"))
            .json(&call)
            .send(),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !tool_requested(thread, call_id).await? {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    Ok(pending)
}

async fn wait_until_finished(thread: &Thread, call_id: &str) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let finished = thread.events(0, 10_000).await?.iter().any(|record| {
                matches!(&record.event, Some(Event::ToolFinished { call_id: done, .. }) if done == call_id)
            });
            if finished {
                return anyhow::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

async fn tool_requested(thread: &Thread, call_id: &str) -> Result<bool> {
    Ok(thread.events(0, 10_000).await?.iter().any(|record| {
        matches!(&record.event, Some(Event::ToolRequested { call_id: requested, .. }) if requested == call_id)
    }))
}

/// A tool call as its `tool_requested` and `tool_finished` events describe it.
struct ToolCall {
    requested: u64,
    call_id: String,
    tool: String,
    origin: Value,
    args: Value,
    preparation: Option<ToolInvocationPreparation>,
    outcome: ToolInvocationOutcome,
    workspace_call: Option<WorkspaceCall>,
}

/// Pairs each request with its finish, which must follow it in the thread's log.
async fn tool_calls(thread: &Thread) -> Result<Vec<ToolCall>> {
    let records = thread.events(0, 10_000).await?;
    let mut calls = Vec::new();
    for record in &records {
        let Some(Event::ToolRequested {
            call_id,
            tool,
            origin,
            args,
            preparation,
            ..
        }) = &record.event
        else {
            continue;
        };
        let (outcome, workspace_call) = records
            .iter()
            .filter(|later| later.cursor > record.cursor)
            .find_map(|later| match &later.event {
                Some(Event::ToolFinished {
                    call_id: finished,
                    outcome,
                    workspace_call,
                }) if finished == call_id => Some((outcome.clone(), workspace_call.clone())),
                _ => None,
            })
            .context("Every requested tool call must finish")?;
        calls.push(ToolCall {
            requested: record.cursor,
            call_id: call_id.clone(),
            tool: tool.clone(),
            origin: origin.clone(),
            args: args.clone(),
            preparation: preparation.clone(),
            outcome,
            workspace_call,
        });
    }
    Ok(calls)
}
