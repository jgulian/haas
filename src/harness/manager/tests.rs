use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use axum::http::{HeaderMap, StatusCode};
use serde_json::json;
use tempfile::TempDir;

use super::*;
use crate::{
    database::{Consistency, Keyed, ModelCaller, NewThread, ThreadMetadata, WorkspaceId},
    file_store::ObjectKey,
    harness::{
        contract::{NativeCall, ToolResult},
        test_support::{
            TestStore, clock, endpoint, items_result, metadata, repository_path, root, text_result,
            workspace_answer,
        },
    },
    tools::{AfterExit, CommandResult, Fork, ShellRequest, ToolCall, WorkspaceResult},
    vm::{DeviceConfig, Usage},
};

fn stored(
    id: i64,
    entry_type: EntryType,
    responds_to: Option<i64>,
    data: Value,
) -> database::LogRow {
    database::LogRow {
        event_id: EventId(id),
        entry_type,
        target: None,
        responds_to: responds_to.map(EventId),
        data,
        issuer: database::Issuer::Harness,
    }
}

#[test]
fn harness_entries_commit_with_their_target_and_read_back_unchanged() {
    let entries = [
        LogEntry::Request {
            request: Request::Client(ToolCall {
                name: "lookup".into(),
                arguments: json!({ "id": 1 }),
            }),
            native: json!("call_1"),
        },
        LogEntry::Request {
            request: Request::Model { body: json!({}) },
            native: Value::Null,
        },
        LogEntry::Log {
            event: Some(Event::TurnStarted),
            native: Some(json!({ "kind": "queue" })),
        },
        LogEntry::Log {
            event: None,
            native: None,
        },
    ];
    let targets: Vec<_> = entries
        .iter()
        .map(|entry| match new_entry(entry).unwrap() {
            NewEntry::Request { target, .. } => Some(target),
            _ => None,
        })
        .collect();
    assert_eq!(
        targets,
        [Some(Target::Client), Some(Target::Model), None, None]
    );

    for (id, entry) in entries.into_iter().enumerate() {
        let (entry_type, data) = match new_entry(&entry).unwrap() {
            NewEntry::Request { data, .. } => (EntryType::Request, data),
            NewEntry::Log(data) => (EntryType::Log, data),
        };
        let row = log_row(stored(id as i64 + 1, entry_type, None, data)).unwrap();
        assert_eq!(row.entry, entry);
    }
    assert!(new_entry(&LogEntry::Rollback { from: EventId(1) }).is_err());
}

#[test]
fn responses_and_rollbacks_read_as_the_contract_has_them() {
    let response = log_row(stored(
        4,
        EntryType::Response,
        Some(3),
        json!({ "type": "client", "output": "done" }),
    ))
    .unwrap();
    assert_eq!(
        response.entry,
        LogEntry::Response {
            response: Response::Client(crate::harness::contract::ToolResult::Output("done".into())),
            responds_to: Some(EventId(3)),
        }
    );
    let rollback = log_row(stored(9, EntryType::Rollback, None, json!({ "from": 5 }))).unwrap();
    assert_eq!(rollback.entry, LogEntry::Rollback { from: EventId(5) });
}

#[test]
fn a_request_stays_unanswered_until_its_response() {
    let request = |id| LogRow {
        id: EventId(id),
        entry: LogEntry::Request {
            request: Request::Model { body: json!({}) },
            native: Value::Null,
        },
    };
    let answer = |id, request| LogRow {
        id: EventId(id),
        entry: LogEntry::Response {
            response: Response::Model { events: Vec::new() },
            responds_to: Some(EventId(request)),
        },
    };
    let mut unanswered = HashMap::new();
    track(&mut unanswered, &[request(2), request(3), answer(4, 2)]);
    assert_eq!(unanswered.keys().collect::<Vec<_>>(), [&EventId(3)]);
    track(&mut unanswered, &[answer(5, 3)]);
    assert!(unanswered.is_empty());
}

#[tokio::test]
async fn slow_harness_work_keeps_its_lease() {
    let directory = TempDir::new().unwrap();
    let (database, _, thread) = codex_thread(directory.path()).await;
    // Renewals come far more often than the lease lapses, so a busy test run cannot lose it.
    let lease_time = Duration::from_secs(3);
    let lease = database
        .claim_thread("test", lease_time)
        .await
        .unwrap()
        .expect("the message makes the thread claimable");
    // Another manager tries to take the thread all along.
    let rival = {
        let database = database.clone();
        tokio::spawn(async move {
            loop {
                // Only a claim that succeeds ends the rival; a busy database is no claim.
                if let Ok(Some(_)) = database.claim_thread("rival", lease_time).await {
                    return;
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
    };
    tokio::select! {
        _ = sleep(lease_time * 2 + Duration::from_secs(1)) => {}
        lost = keep_alive(&lease, Duration::from_millis(250), lease_time) => {
            lost.unwrap();
            panic!("the lease was lost while renewed");
        }
    }
    assert!(!rival.is_finished(), "the lease outlived its own duration");
    rival.abort();
    let last = database.read_log(thread, EventId(0), 1000).await.unwrap();
    let read_through = last.last().unwrap().event_id;
    assert!(matches!(
        lease.commit(read_through, Vec::new(), true).await.unwrap(),
        Commit::Committed { .. }
    ));
}

#[tokio::test]
async fn work_stops_once_its_lease_is_lost() {
    let directory = TempDir::new().unwrap();
    let (database, _, _) = codex_thread(directory.path()).await;
    let lease_time = Duration::from_secs(1);
    let lease = database
        .claim_thread("test", lease_time)
        .await
        .unwrap()
        .expect("the message makes the thread claimable");
    // Renewals come too late: another manager claims the expired thread first.
    let rival = {
        let database = database.clone();
        tokio::spawn(async move {
            loop {
                if let Ok(Some(_)) = database.claim_thread("rival", THREAD_LEASE).await {
                    return;
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
    };
    let started = Instant::now();
    tokio::select! {
        _ = sleep(Duration::from_secs(30)) => panic!("the lost lease went unnoticed"),
        lost = keep_alive(&lease, lease_time * 3, lease_time) => lost.unwrap(),
    }
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(rival.is_finished());
}

/// The first unanswered request with `target`, polling until one appears.
async fn requested(database: &Database, thread: ThreadId, target: Target) -> database::LogRow {
    loop {
        let rows = database.read_log(thread, EventId(0), 1000).await.unwrap();
        let open = rows.iter().find(|row| {
            row.target == Some(target)
                && !rows
                    .iter()
                    .any(|other| other.responds_to == Some(row.event_id))
        });
        if let Some(row) = open {
            return row.clone();
        }
        sleep(POLL_INTERVAL).await;
    }
}

#[tokio::test]
#[ignore = "requires bun run setup: the patched OpenCode and the thread plugin under .haas"]
async fn real_opencode_runs_a_turn_through_the_database() {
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
            Consistency::default(),
            None,
        )
        .await
        .unwrap()
    else {
        unreachable!("a new key creates a workspace");
    };
    let thread = NewThread {
        parent_thread_id: None,
        workspace_id: workspace,
        harness: HarnessType::OpenCode,
        system_prompt: None,
        available_tools: json!([]),
        metadata: ThreadMetadata {
            model: "gpt-5".into(),
            name: None,
            agent: None,
            reasoning_effort: None,
            forked_through: None,
            depth: 0,
            model_calls: ModelCaller::Client,
        },
    };
    let Some(Keyed::Created(thread)) = database.create_thread(&thread, None).await.unwrap() else {
        unreachable!("the workspace is alive");
    };
    database
        .append_response(
            thread,
            None,
            &json!({ "type": "user_message", "text": "Say hi" }),
        )
        .await
        .unwrap();

    let harness = OpenCodeHarness::start(OpenCodeHarnessConfig {
        binary: repository_path(".haas/bin/opencode"),
        plugin: repository_path(".haas/build/thread.js"),
        context_limit: 100_000,
        output_limit: 4_000,
        file_store: TestStore::new().store,
        api_key: None,
        model_url: String::new(),
    })
    .await
    .expect("OpenCode starts");
    let lease = database
        .claim_thread("test", THREAD_LEASE)
        .await
        .unwrap()
        .expect("the message makes the thread claimable");
    let driven = {
        let database = database.clone();
        tokio::spawn(async move {
            drive(
                &harness,
                lease,
                &database,
                &*TestStore::new().store,
                &Client::new(),
            )
            .await
        })
    };

    // The test answers as the workspace service and as the client would.
    answer_turn(&database, workspace).await;
    let model = requested(&database, thread, Target::Model).await;
    let result = serde_json::to_value(text_result("r1", "Hi.")).unwrap();
    database
        .append_response(thread, Some(model.event_id), &result)
        .await
        .unwrap();

    // The turn ends with nothing unanswered, so the manager releases the thread.
    tokio::time::timeout(Duration::from_secs(120), driven)
        .await
        .expect("the manager finishes the turn")
        .unwrap()
        .unwrap();
    let rows = read_stored(&database, thread, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    assert!(rows.iter().any(|row| matches!(
        row.entry,
        LogEntry::Log {
            event: Some(Event::TurnFinished { .. }),
            ..
        }
    )));
    assert!(
        database
            .claim_thread("test", THREAD_LEASE)
            .await
            .unwrap()
            .is_none(),
        "the released thread has nothing new to claim"
    );
}

/// Claims the workspace and answers its open requests: the metadata and clock a turn waits for,
/// which come in one batch, and checkpoints.
async fn answer_turn(database: &Database, workspace: WorkspaceId) {
    let lease = loop {
        if let Some(lease) = database
            .claim_workspace("test", THREAD_LEASE, |_| true)
            .await
            .unwrap()
        {
            break lease;
        }
        sleep(POLL_INTERVAL).await;
    };
    assert_eq!(lease.workspace().id, workspace);
    let mut event = loop {
        if let Some(event) = lease.next_event().await.unwrap() {
            break Some(event);
        }
        sleep(POLL_INTERVAL).await;
    };
    while let Some(next) = event {
        let (Request::Workspace(request), _) = Request::from_stored(next.data.clone()).unwrap()
        else {
            panic!("a workspace event holds a workspace request");
        };
        let answer = match request.tool {
            WorkspaceTool::Metadata => workspace_answer(WorkspaceResult::Metadata(metadata())),
            WorkspaceTool::Clock => clock(),
            WorkspaceTool::Checkpoint => workspace_answer(WorkspaceResult::Checkpoint),
            tool => panic!("these threads ask the workspace for no {tool:?}"),
        };
        let answer = serde_json::to_value(answer).unwrap();
        lease
            .respond(&next, &answer, None, None, &Usage::default())
            .await
            .unwrap();
        event = lease.next_event().await.unwrap();
    }
    lease.release().await.unwrap();
}

/// A harness that returns one scripted batch per advance and records every row it is shown.
/// Its session holds `native` as its live model call.
#[derive(Default)]
struct Scripted {
    batches: Mutex<VecDeque<Vec<LogEntry>>>,
    shown: Mutex<Vec<LogRow>>,
    native: Option<NativeCall>,
}

#[async_trait]
impl Harness for Scripted {
    type Session = ();

    async fn open(&self, _: &ThreadConfiguration, history: &[LogRow]) -> Result<(), ()> {
        self.shown.lock().unwrap().extend(history.iter().cloned());
        Ok(())
    }

    async fn advance(&self, _: &mut (), rows: Vec<LogRow>) -> Result<Advanced, ()> {
        self.shown.lock().unwrap().extend(rows);
        Ok(Advanced {
            entries: self.batches.lock().unwrap().pop_front().unwrap_or_default(),
            wake_at: None,
        })
    }

    fn native_call(&self, _: &()) -> Option<NativeCall> {
        self.native.clone()
    }

    async fn freeze(&self, _: ()) -> Result<(), ()> {
        Ok(())
    }

    fn fork(_: &[LogRow], _: Fork) -> Option<Vec<LogRow>> {
        None
    }
}

/// A harness with nothing to do whose freeze sends the thread a message and tries to claim the
/// thread as another manager would, recording whether the claim succeeded.
struct ClaimsWhileFreezing {
    database: Database,
    thread: ThreadId,
    claimed: Mutex<Option<bool>>,
}

#[async_trait]
impl Harness for ClaimsWhileFreezing {
    type Session = ();

    async fn open(&self, _: &ThreadConfiguration, _: &[LogRow]) -> Result<(), ()> {
        Ok(())
    }

    async fn advance(&self, _: &mut (), _: Vec<LogRow>) -> Result<Advanced, ()> {
        Ok(Advanced {
            entries: Vec::new(),
            wake_at: None,
        })
    }

    fn native_call(&self, _: &()) -> Option<NativeCall> {
        None
    }

    async fn freeze(&self, _: ()) -> Result<(), ()> {
        self.database
            .append_response(
                self.thread,
                None,
                &json!({ "type": "user_message", "text": "Again" }),
            )
            .await
            .unwrap();
        let rival = self
            .database
            .claim_thread("rival", THREAD_LEASE)
            .await
            .unwrap();
        *self.claimed.lock().unwrap() = Some(rival.is_some());
        Ok(())
    }

    fn fork(_: &[LogRow], _: Fork) -> Option<Vec<LogRow>> {
        None
    }
}

#[tokio::test]
async fn a_thread_is_released_only_after_its_session_is_frozen() {
    let directory = TempDir::new().unwrap();
    let (database, _, thread) = codex_thread(directory.path()).await;
    let lease = database
        .claim_thread("test", THREAD_LEASE)
        .await
        .unwrap()
        .expect("the message makes the thread claimable");
    let harness = ClaimsWhileFreezing {
        database: database.clone(),
        thread,
        claimed: Mutex::new(None),
    };
    run_session(
        &harness,
        &lease,
        &database,
        &*TestStore::new().store,
        &Client::new(),
    )
    .await
    .unwrap();
    assert_eq!(*harness.claimed.lock().unwrap(), Some(false));
    // The message sent while freezing made the final commit stale, which releases the thread.
    assert!(
        database
            .claim_thread("rival", THREAD_LEASE)
            .await
            .unwrap()
            .is_some()
    );
}

/// Polls `lease` until the workspace has a request without a response.
async fn next_event(lease: &database::WorkspaceLease) -> database::WorkspaceEvent {
    loop {
        if let Some(event) = lease.next_event().await.unwrap() {
            return event;
        }
        sleep(POLL_INTERVAL).await;
    }
}

#[tokio::test]
async fn a_checkpoint_goes_ahead_of_a_waiting_model_request_unseen_by_the_harness() {
    let directory = TempDir::new().unwrap();
    let url = format!(
        "sqlite:{}?mode=rwc",
        directory.path().join("haas.sqlite").display()
    );
    let database = Database::open(&url).await.unwrap();
    let consistency = Consistency {
        model: true,
        external_tool: false,
        workspace: false,
    };
    let Keyed::Created(workspace) = database
        .create_workspace(
            None,
            None,
            &DeviceConfig::default(),
            None,
            consistency,
            None,
        )
        .await
        .unwrap()
    else {
        unreachable!("a new key creates a workspace");
    };
    let thread = NewThread {
        parent_thread_id: None,
        workspace_id: workspace,
        harness: HarnessType::OpenCode,
        system_prompt: None,
        available_tools: json!([]),
        metadata: ThreadMetadata {
            model: "gpt-5".into(),
            name: None,
            agent: None,
            reasoning_effort: None,
            forked_through: None,
            depth: 0,
            model_calls: ModelCaller::Client,
        },
    };
    let Some(Keyed::Created(thread)) = database.create_thread(&thread, None).await.unwrap() else {
        unreachable!("the workspace is alive");
    };
    database
        .append_response(
            thread,
            None,
            &json!({ "type": "user_message", "text": "Run it" }),
        )
        .await
        .unwrap();

    let shell = Request::Workspace(WorkspaceRequest {
        tool: WorkspaceTool::Shell(ShellRequest {
            argv: vec!["true".into()],
            workdir: "/workspace".into(),
            stdin: None,
            tty: false,
            yield_time_ms: None,
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        }),
        checkpoint: false,
    });
    let model = Request::Model { body: json!({}) };
    let harness = Arc::new(Scripted::default());
    harness.batches.lock().unwrap().extend([
        vec![LogEntry::Request {
            request: shell,
            native: Value::Null,
        }],
        vec![LogEntry::Request {
            request: model,
            native: Value::Null,
        }],
    ]);
    let lease = database
        .claim_thread("test", THREAD_LEASE)
        .await
        .unwrap()
        .expect("the message makes the thread claimable");
    let driven = {
        let database = database.clone();
        let harness = harness.clone();
        tokio::spawn(async move {
            drive(
                &*harness,
                lease,
                &database,
                &*TestStore::new().store,
                &Client::new(),
            )
            .await
        })
    };

    // The shell call is answered without a save, so the model request must wait for one.
    let workspace_lease = loop {
        if let Some(lease) = database
            .claim_workspace("test", THREAD_LEASE, |_| true)
            .await
            .unwrap()
        {
            break lease;
        }
        sleep(POLL_INTERVAL).await;
    };
    let event = next_event(&workspace_lease).await;
    let ran = workspace_answer(WorkspaceResult::Command(CommandResult {
        output: String::new(),
        exit_code: Some(0),
        session_id: None,
        timed_out: false,
        wall_time_ms: 1,
    }));
    workspace_lease
        .respond(
            &event,
            &serde_json::to_value(ran).unwrap(),
            None,
            None,
            &Usage::default(),
        )
        .await
        .unwrap();
    let checkpoint = next_event(&workspace_lease).await;
    assert_eq!(
        checkpoint.data,
        json!({ "type": "workspace", "tool": "checkpoint", "native": null })
    );
    let model = requested(&database, thread, Target::Model).await;
    assert_eq!(model.event_id.0, checkpoint.request.0 + 1);
    assert!(
        database
            .pending_requests(None, &[Target::Model])
            .await
            .unwrap()
            .is_empty()
    );

    // Its answer releases the model request and is nothing new to the harness.
    let checkpointed = workspace_answer(WorkspaceResult::Checkpoint);
    workspace_lease
        .respond(
            &checkpoint,
            &serde_json::to_value(checkpointed).unwrap(),
            None,
            Some("saves/1"),
            &Usage::default(),
        )
        .await
        .unwrap();
    let pending = database
        .pending_requests(None, &[Target::Model])
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request, model.event_id);
    let result = serde_json::to_value(text_result("r1", "Done.")).unwrap();
    database
        .append_response(thread, Some(model.event_id), &result)
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(30), driven)
        .await
        .expect("the manager finishes the turn")
        .unwrap()
        .unwrap();
    let shown = harness.shown.lock().unwrap();
    assert!(!shown.iter().any(|row| row.entry.is_checkpoint()));
    assert!(shown.iter().any(|row| matches!(
        row.entry,
        LogEntry::Response {
            responds_to: Some(id),
            ..
        } if id == model.event_id
    )));
}

/// A database in `directory` with one thread whose harness makes its own model calls, and a
/// first user message.
async fn harness_calling_thread(directory: &Path) -> (Database, ThreadId) {
    let database = Database::open(&sqlite_url(directory)).await.unwrap();
    let Keyed::Created(workspace) = database
        .create_workspace(
            None,
            None,
            &DeviceConfig::default(),
            None,
            Consistency::default(),
            None,
        )
        .await
        .unwrap()
    else {
        unreachable!("a new key creates a workspace");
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
    database
        .append_response(
            thread,
            None,
            &json!({ "type": "user_message", "text": "Hi" }),
        )
        .await
        .unwrap();
    (database, thread)
}

#[tokio::test]
async fn the_manager_sends_the_live_call_of_a_harness_that_makes_its_own_model_calls() {
    let directory = TempDir::new().unwrap();
    let (database, _) = harness_calling_thread(directory.path()).await;
    let reply = "data: {\"type\":\"response.completed\"}\n\n";
    let (url, received) = endpoint(StatusCode::OK, reply).await;
    let harness = Scripted {
        native: Some(NativeCall {
            url,
            headers: HeaderMap::new(),
        }),
        ..Scripted::default()
    };
    harness
        .batches
        .lock()
        .unwrap()
        .extend([vec![LogEntry::Request {
            request: Request::Model {
                body: json!({ "input": "Hi" }),
            },
            native: Value::Null,
        }]]);
    let lease = database
        .claim_thread("test", THREAD_LEASE)
        .await
        .unwrap()
        .expect("the message makes the thread claimable");

    tokio::time::timeout(
        Duration::from_secs(30),
        drive(
            &harness,
            lease,
            &database,
            &*TestStore::new().store,
            &Client::new(),
        ),
    )
    .await
    .expect("the manager answers the call and finishes the turn")
    .unwrap();
    let received = received.lock().unwrap();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].1, json!({ "input": "Hi" }));
    let shown = harness.shown.lock().unwrap();
    assert!(shown.iter().any(|row| matches!(
        &row.entry,
        LogEntry::Response {
            response: Response::Model { events },
            responds_to: Some(_),
        } if events == &[json!({ "type": "response.completed" })]
    )));
}

#[tokio::test]
async fn a_model_request_whose_call_the_session_let_go_of_is_never_sent() {
    let directory = TempDir::new().unwrap();
    let (database, thread) = harness_calling_thread(directory.path()).await;
    let harness = Arc::new(Scripted::default());
    harness
        .batches
        .lock()
        .unwrap()
        .extend([vec![LogEntry::Request {
            request: Request::Model { body: json!({}) },
            native: Value::Null,
        }]]);
    let lease = database
        .claim_thread("test", THREAD_LEASE)
        .await
        .unwrap()
        .expect("the message makes the thread claimable");
    let driven = {
        let database = database.clone();
        let harness = harness.clone();
        tokio::spawn(async move {
            drive(
                &*harness,
                lease,
                &database,
                &*TestStore::new().store,
                &Client::new(),
            )
            .await
        })
    };

    let model = requested(&database, thread, Target::Model).await;
    sleep(POLL_INTERVAL * 5).await;
    let rows = database
        .read_log(thread, model.event_id, 100)
        .await
        .unwrap();
    assert!(rows.is_empty(), "{rows:?}");
    driven.abort();
}

/// A database file in `directory` with one Codex thread, which may call the thread tool `echo`,
/// and a first user message.
async fn codex_thread(directory: &Path) -> (Database, WorkspaceId, ThreadId) {
    let database = Database::open(&sqlite_url(directory)).await.unwrap();
    let Keyed::Created(workspace) = database
        .create_workspace(
            None,
            None,
            &DeviceConfig::default(),
            None,
            Consistency::default(),
            None,
        )
        .await
        .unwrap()
    else {
        unreachable!("a new key creates a workspace");
    };
    let echo = ToolDefinition {
        name: "echo".into(),
        description: "Echo the given text.".into(),
        parameters: json!({
            "type": "object",
            "properties": { "text": { "type": "string" } },
            "required": ["text"],
        }),
    };
    let thread = NewThread {
        parent_thread_id: None,
        workspace_id: workspace,
        harness: HarnessType::Codex,
        system_prompt: None,
        available_tools: json!([echo]),
        metadata: ThreadMetadata {
            model: "gpt-5.6-sol".into(),
            name: None,
            agent: None,
            reasoning_effort: None,
            forked_through: None,
            depth: 0,
            model_calls: ModelCaller::Client,
        },
    };
    let Some(Keyed::Created(thread)) = database.create_thread(&thread, None).await.unwrap() else {
        unreachable!("the workspace is alive");
    };
    database
        .append_response(
            thread,
            None,
            &json!({ "type": "user_message", "text": "Echo twice" }),
        )
        .await
        .unwrap();
    (database, workspace, thread)
}

fn sqlite_url(directory: &Path) -> String {
    format!(
        "sqlite:{}?mode=rwc",
        directory.join("haas.sqlite").display()
    )
}

async fn codex_harness() -> CodexHarness {
    CodexHarness::start(CodexHarnessConfig {
        binary: std::env::var_os("HAAS_CODEX_BIN").map(PathBuf::from),
        root: root().to_owned(),
        file_store: TestStore::new().store,
        auth: None,
        model_url: String::new(),
    })
    .await
    .expect("Codex starts")
}

/// Drive the thread as the harness manager's claim loop does: claim it whenever it has work
/// and its last lease has expired, and drive it until it is released or its commit is stale.
fn manage(harness: CodexHarness, database: &Database) -> tokio::task::JoinHandle<()> {
    let database = database.clone();
    tokio::spawn(async move {
        loop {
            match database.claim_thread("test", THREAD_LEASE).await.unwrap() {
                Some(lease) => drive(
                    &harness,
                    lease,
                    &database,
                    &*TestStore::new().store,
                    &Client::new(),
                )
                .await
                .unwrap(),
                None => sleep(POLL_INTERVAL).await,
            }
        }
    })
}

/// Wait until the thread's turn has finished.
async fn turn_finished(database: &Database, thread: ThreadId) {
    loop {
        let rows = database.read_log(thread, EventId(0), 1000).await.unwrap();
        if rows
            .iter()
            .any(|row| row.data["event"]["type"] == "turn_finished")
        {
            return;
        }
        sleep(POLL_INTERVAL).await;
    }
}

async fn respond(
    database: &Database,
    thread: ThreadId,
    request: &database::LogRow,
    response: Response,
) {
    let response = serde_json::to_value(response).unwrap();
    database
        .append_response(thread, Some(request.event_id), &response)
        .await
        .unwrap();
}

/// A thread's whole log, row by row, as the database stores it.
async fn stored_log(database: &Database, thread: ThreadId) -> Vec<Value> {
    read_stored(database, thread, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            json!({
                "id": row.event_id.0,
                "type": format!("{:?}", row.entry_type),
                "target": row.target.map(|target| format!("{target:?}")),
                "responds_to": row.responds_to.map(|id| id.0),
                "data": row.data,
            })
        })
        .collect()
}

/// Every JSON path where `left` and `right` differ.
fn differences(left: &Value, right: &Value, path: &str, found: &mut Vec<String>) {
    match (left, right) {
        (Value::Object(left), Value::Object(right)) => {
            let keys: std::collections::BTreeSet<&String> =
                left.keys().chain(right.keys()).collect();
            for key in keys {
                let (Some(left), Some(right)) = (left.get(key), right.get(key)) else {
                    found.push(format!("{path}.{key}"));
                    continue;
                };
                differences(left, right, &format!("{path}.{key}"), found);
            }
        }
        (Value::Array(left), Value::Array(right)) if left.len() == right.len() => {
            for (index, (left, right)) in left.iter().zip(right).enumerate() {
                differences(left, right, &format!("{path}[{index}]"), found);
            }
        }
        _ if left != right => found.push(format!("{path}: {left} != {right}")),
        _ => {}
    }
}

/// Clear, in the rows after `fork`, the fields each run of a fork produces for itself:
/// - a cell step's `at`, when that run's manager delivered the input;
/// - the `Wall time` of an `exec` output, measured from the cell's start to that delivery;
/// - a model request's `client_metadata`, `prompt_cache_key` and input item `id`s, which each
///   Codex app-server generates for its own threads.
fn strip_per_run_fields(log: &mut [Value], fork: EventId) {
    for row in log
        .iter_mut()
        .filter(|row| row["id"].as_i64() > Some(fork.0))
    {
        let data = &mut row["data"];
        if data["native"]["kind"] == "cell"
            && let Some(record) = data["native"]["value"].as_object_mut()
        {
            record.remove("at");
        }
        if let Some(body) = data.get_mut("body").and_then(Value::as_object_mut) {
            body.remove("client_metadata");
            body.remove("prompt_cache_key");
            for item in body
                .get_mut("input")
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                if let Some(item) = item.as_object_mut() {
                    item.remove("id");
                }
            }
        }
        strip_wall_time(data);
    }
}

/// Replace the seconds in every `exec` output header's `Wall time … seconds` line.
fn strip_wall_time(value: &mut Value) {
    match value {
        Value::String(text) => {
            if let Some(start) = text.find("\nWall time ")
                && let Some(length) = text[start..].find(" seconds\n")
            {
                text.replace_range(start..start + length, "\nWall time <stripped>");
            }
        }
        Value::Array(items) => items.iter_mut().for_each(strip_wall_time),
        Value::Object(fields) => fields.values_mut().for_each(strip_wall_time),
        _ => {}
    }
}

/// Finish the turn from a forked database: answer the script's second call and the model's
/// final request the same way every copy is answered, then return the thread's log.
async fn finish_fork(directory: &Path, thread: ThreadId) -> Vec<Value> {
    let database = Database::open(&sqlite_url(directory)).await.unwrap();
    let manager = manage(codex_harness().await, &database);
    let second = requested(&database, thread, Target::Client).await;
    respond(
        &database,
        thread,
        &second,
        Response::Client(ToolResult::Output("one and two".into())),
    )
    .await;
    let model = requested(&database, thread, Target::Model).await;
    respond(
        &database,
        thread,
        &model,
        text_result("r2", "Echoed twice."),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(120), turn_finished(&database, thread))
        .await
        .expect("the manager finishes the turn");
    // A released thread has nothing to claim; let the manager settle before reading the log.
    sleep(THREAD_RENEW_INTERVAL).await;
    manager.abort();
    let _ = manager.await;
    stored_log(&database, thread).await
}

#[tokio::test]
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_forks_of_a_suspended_exec_cell_finish_identically() {
    let original = TempDir::new().unwrap();
    let (database, workspace, thread) = codex_thread(original.path()).await;
    let manager = manage(codex_harness().await, &database);
    answer_turn(&database, workspace).await;

    // The model runs a script that calls the thread's tool twice, the second call depending on
    // the first.
    let model = requested(&database, thread, Target::Model).await;
    let script = "const first = await tools.echo({ text: 'one' });\n\
                  const second = await tools.echo({ text: `${first} and two` });\n\
                  text(`${first} | ${second}`);";
    let exec = json!({
        "type": "custom_tool_call", "id": "ctc_1", "call_id": "call_exec", "name": "exec",
        "input": script, "status": "completed",
    });
    respond(&database, thread, &model, items_result("r1", vec![exec])).await;
    let first = requested(&database, thread, Target::Client).await;
    assert_eq!(first.data["arguments"], json!({ "text": "one" }));
    respond(
        &database,
        thread,
        &first,
        Response::Client(ToolResult::Output("one".into())),
    )
    .await;

    // The cell is suspended on its second call: stop the manager and copy the database twice.
    let second = loop {
        let open = requested(&database, thread, Target::Client).await;
        if open.event_id != first.event_id {
            break open;
        }
    };
    assert_eq!(second.data["arguments"], json!({ "text": "one and two" }));
    manager.abort();
    let _ = manager.await;
    drop(database);
    let forks = [TempDir::new().unwrap(), TempDir::new().unwrap()];
    for fork in &forks {
        for name in ["haas.sqlite", "haas.sqlite-wal"] {
            let from = original.path().join(name);
            if from.exists() {
                std::fs::copy(&from, fork.path().join(name)).unwrap();
            }
        }
    }

    // Two independent managers, each with its own copy and its own Codex, finish the turn.
    let (left, right) = tokio::join!(
        finish_fork(forks[0].path(), thread),
        finish_fork(forks[1].path(), thread)
    );
    let (mut left, mut right) = (left, right);
    let combined = left.iter().any(|row| {
        row["data"]["native"]["value"]["record"] == "observed"
            && row["data"]["native"]["value"]["output"][1]["text"] == "one | one and two"
    });
    assert!(combined, "the script combined both results");
    strip_per_run_fields(&mut left, second.event_id);
    strip_per_run_fields(&mut right, second.event_id);
    let mut found = Vec::new();
    differences(&json!(left), &json!(right), "log", &mut found);
    assert!(found.is_empty(), "the forks differ:\n{}", found.join("\n"));
    assert!(
        left.iter()
            .any(|row| row["data"]["event"]["type"] == "turn_finished")
    );
}

/// Drive every thread with work as the harness manager's claim loop does: each claimed thread
/// runs as its own task.
fn manage_all(harness: Arc<CodexHarness>, database: &Database) -> tokio::task::JoinHandle<()> {
    let database = database.clone();
    tokio::spawn(async move {
        loop {
            match database.claim_thread("test", THREAD_LEASE).await.unwrap() {
                Some(lease) => {
                    let harness = Arc::clone(&harness);
                    let database = database.clone();
                    tokio::spawn(async move {
                        drive(
                            &*harness,
                            lease,
                            &database,
                            &*TestStore::new().store,
                            &Client::new(),
                        )
                        .await
                        .unwrap()
                    });
                }
                None => sleep(POLL_INTERVAL).await,
            }
        }
    })
}

/// A model result's item calling the multi-agent v2 tool `name`.
fn collaboration_call(call_id: &str, name: &str, arguments: Value) -> Value {
    json!({
        "type": "function_call", "id": format!("fc_{call_id}"), "call_id": call_id,
        "name": name, "namespace": "collaboration", "arguments": arguments.to_string(),
        "status": "completed",
    })
}

/// The output the model request `body` gives call `call_id`.
fn call_output<'a>(body: &'a Value, call_id: &str) -> &'a Value {
    &body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call_output" && item["call_id"] == call_id)
        .unwrap_or_else(|| panic!("no output for {call_id} in {body}"))["output"]
}

#[tokio::test]
#[ignore = "requires the pinned codex-cli that bun run setup fetches into .haas/codex/bin; HAAS_CODEX_BIN overrides it"]
async fn real_codex_v2_agents_spawn_wait_and_list_through_the_answerer() {
    let directory = TempDir::new().unwrap();
    let (database, workspace, parent) = codex_thread(directory.path()).await;
    let manager = manage_all(Arc::new(codex_harness().await), &database);
    let answerer = tokio::spawn(super::agents::run(database.clone()));
    let workspace_service = {
        let database = database.clone();
        tokio::spawn(async move {
            loop {
                answer_turn(&database, workspace).await;
            }
        })
    };
    let within = |seconds| Duration::from_secs(seconds);
    let model = |thread| {
        let database = database.clone();
        async move {
            tokio::time::timeout(within(120), requested(&database, thread, Target::Model))
                .await
                .expect("the thread asks its model")
        }
    };

    let first = model(parent).await;
    let spawn = collaboration_call(
        "call_spawn",
        "spawn_agent",
        json!({ "task_name": "helper", "message": "Say done", "fork_turns": "none" }),
    );
    respond(&database, parent, &first, items_result("r1", vec![spawn])).await;
    let child = tokio::time::timeout(within(60), async {
        loop {
            if let Some(child) = database.children(Some(parent), false).await.unwrap().pop() {
                return child;
            }
            sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .expect("the answerer spawns the child");
    assert_eq!(child.metadata.name.as_deref(), Some("/root/helper"));

    // The parent waits before the child answers, so the wait sees the child finish.
    let second = model(parent).await;
    let wait = collaboration_call("call_wait", "wait_agent", json!({}));
    respond(&database, parent, &second, items_result("r2", vec![wait])).await;
    tokio::time::timeout(within(60), requested(&database, parent, Target::Thread))
        .await
        .expect("the parent asks to wait");
    let child_model = model(child.id).await;
    respond(
        &database,
        child.id,
        &child_model,
        text_result("c1", "child done"),
    )
    .await;

    let third = model(parent).await;
    assert_eq!(
        call_output(&third.data["body"], "call_wait"),
        r#"{"message":"Wait completed.","timed_out":false}"#
    );
    let list = collaboration_call("call_list", "list_agents", json!({}));
    respond(&database, parent, &third, items_result("r3", vec![list])).await;

    let fourth = model(parent).await;
    let body = &fourth.data["body"];
    assert_eq!(
        call_output(body, "call_spawn"),
        r#"{"task_name":"/root/helper"}"#
    );
    assert_eq!(
        call_output(body, "call_list"),
        r#"{"agents":[{"agent_name":"/root/helper","agent_status":{"completed":"child done"}}]}"#
    );
    let mailbox = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "agent_message")
        .unwrap_or_else(|| panic!("no mailbox message in {body}"));
    assert_eq!(mailbox["author"], "/root/helper");
    assert_eq!(mailbox["recipient"], "/root");
    assert_eq!(
        mailbox["content"][0]["text"],
        "Message Type: FINAL_ANSWER\nTask name: /root\nSender: /root/helper\nPayload:\nchild done"
    );
    respond(&database, parent, &fourth, text_result("r4", "Done.")).await;
    tokio::time::timeout(within(60), turn_finished(&database, parent))
        .await
        .expect("the parent's turn finishes");
    manager.abort();
    answerer.abort();
    workspace_service.abort();
}

#[tokio::test]
async fn images_are_committed_and_reopen_as_references() {
    let directory = TempDir::new().unwrap();
    let (database, _, thread) = codex_thread(directory.path()).await;
    let test = TestStore::new();
    let url = "data:image/png;base64,cG5n";
    let body = json!({ "input": [{ "type": "input_image", "image_url": url }] });
    let first = Scripted::default();
    first
        .batches
        .lock()
        .unwrap()
        .push_back(vec![LogEntry::Request {
            request: Request::Model { body: body.clone() },
            native: Value::Null,
        }]);
    let lease = database.claim_thread("test", THREAD_LEASE).await.unwrap();
    let driven = {
        let database = database.clone();
        let store = test.store.clone();
        tokio::spawn(async move {
            drive(&first, lease.unwrap(), &database, &*store, &Client::new()).await
        })
    };

    let model = requested(&database, thread, Target::Model).await;
    let reference = model.data["body"]["input"][0]["image_url"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(reference.starts_with("haas-file:image/png;files/"));
    let key = ObjectKey::new(reference.split_once(';').unwrap().1).unwrap();
    assert_eq!(test.store.get_bytes(&key).await.unwrap().as_ref(), b"png");
    respond(&database, thread, &model, text_result("r1", "A PNG.")).await;
    driven.await.unwrap().unwrap();

    database
        .append_response(
            thread,
            None,
            &json!({ "type": "user_message", "text": "Again" }),
        )
        .await
        .unwrap();
    let second = Scripted::default();
    let lease = database.claim_thread("test", THREAD_LEASE).await.unwrap();
    drive(
        &second,
        lease.unwrap(),
        &database,
        &*test.store,
        &Client::new(),
    )
    .await
    .unwrap();
    let detached = json!({ "input": [{ "type": "input_image", "image_url": reference }] });
    let shown = second.shown.lock().unwrap();
    assert!(shown.iter().any(|row| matches!(
        &row.entry,
        LogEntry::Request { request: Request::Model { body: shown }, .. } if *shown == detached
    )));
}
