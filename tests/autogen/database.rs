#[path = "support/invocations.rs"]
mod invocations;

#[path = "support/inspect.rs"]
mod inspect;

use haas::harness::{Event, HarnessType, ToolInvocationOutcome};
use std::sync::Arc;

use anyhow::Result;
use haas::database::*;
use haas::session::{ClientTool, Consistency};
use haas::tools::analyze;
use haas::workspace::{CheckpointKind, CheckpointSlot};
use serde_json::{Value, json};
use tokio::sync::Barrier;

fn native(value: Value) -> NewEvent {
    NewEvent {
        event: None,
        native: Some(value),
    }
}

fn new_thread(native_id: &str) -> ThreadRecord {
    ThreadRecord {
        parent_thread_id: None,
        harness_type: HarnessType::OpenCode,
        harness_thread_id: native_id.into(),
    }
}

fn new_session(workspace_id: &str) -> SessionRecord {
    SessionRecord {
        workspace_id: workspace_id.into(),
        consistency: Consistency::Interactive,
        tools: Vec::new(),
        first_thread: new_thread("native-first"),
    }
}

#[tokio::test]
async fn handles_and_records_survive_reopening() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("sessions.sqlite");
    let tool = ClientTool {
        name: "lookup".into(),
        description: "Find a record.".into(),
        parameters: r#"{"type":"object"}"#.into(),
    };
    let session_id;
    let thread_id;
    {
        let database = Database::new(SqliteStore::open(&path).await?);
        database
            .create_workspace(workspace_record("workspace"))
            .await?;
        let mut session = database
            .create_session(SessionRecord {
                consistency: Consistency::Full,
                tools: vec![tool.clone()],
                ..new_session("workspace")
            })
            .await?;
        session_id = session.id().to_owned();
        let initial = session.threads().await?;
        assert_eq!(initial.len(), 1);
        assert!(!session.record().closed);
        let parent_thread_id = initial[0].id().to_owned();

        let thread = session
            .add_thread(ThreadRecord {
                parent_thread_id: Some(parent_thread_id.clone()),
                ..new_thread("native-second")
            })
            .await?;
        thread_id = thread.id().to_owned();
        thread
            .append_events(vec![NewEvent {
                event: Some(Event::Compacted),
                native: Some(json!({"type": "text", "text": "hello"})),
            }])
            .await?;
        session.close().await?;
        let mut workspace = database
            .workspace(&session.record().workspace_id)
            .await?
            .unwrap();
        workspace
            .commit_checkpoint(CheckpointSlot::Two, CheckpointKind::Hibernate, 1, None)
            .await?;
    }

    let database = Database::new(SqliteStore::open(&path).await?);
    let session = database.session(&session_id).await?.unwrap();
    let threads = session.threads().await?;
    assert_eq!(threads.len(), 2);
    assert!(session.record().closed);
    assert_eq!(session.record().consistency, Consistency::Full);
    assert_eq!(session.record().tools, vec![tool]);
    let thread = database.thread(&thread_id).await?.unwrap();
    let record = thread.record();
    assert_eq!(record.session_id, session_id);
    assert_eq!(record.parent_thread_id.as_deref(), Some(threads[0].id()));
    assert_eq!(record.harness_type, HarnessType::OpenCode);
    assert_eq!(record.harness_thread_id, "native-second");
    let stored = thread.events(0, 10).await?.remove(0);
    assert_eq!(stored.event, Some(Event::Compacted));
    assert_eq!(
        stored.native,
        Some(json!({"type": "text", "text": "hello"}))
    );
    let workspace = database
        .workspace(&session.record().workspace_id)
        .await?
        .unwrap();
    assert_eq!(workspace.record().state, WorkspaceState::Swapped);
    assert_eq!(
        workspace.checkpoint().await?,
        Some(WorkspaceCheckpoint {
            slot: CheckpointSlot::Two,
            kind: CheckpointKind::Hibernate,
            generation: 1,
            through: 0,
        })
    );
    database
        .create_workspace(workspace_record("another"))
        .await?;
    let another = database.create_session(new_session("another")).await?;
    assert_ne!(another.id(), session_id);
    Ok(())
}

#[tokio::test]
async fn child_thread_parent_must_belong_to_the_same_session() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = SqliteStore::open(directory.path().join("sessions.sqlite")).await?;
    let database = Database::new(store);
    for workspace in ["a", "b"] {
        database
            .create_workspace(workspace_record(workspace))
            .await?;
    }
    let a = database.create_session(new_session("a")).await?;
    let b = database.create_session(new_session("b")).await?;
    let parent_id = a.threads().await?.remove(0).id().to_owned();

    let error = b
        .add_thread(ThreadRecord {
            parent_thread_id: Some(parent_id),
            ..new_thread("native-child")
        })
        .await
        .err()
        .expect("cross-session parent should be rejected");

    assert!(
        error
            .to_string()
            .contains("Parent thread not found in session")
    );
    assert_eq!(b.threads().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn failed_session_creation_preserves_existing_workspace() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("sessions.sqlite");
    let store = SqliteStore::open(&path).await?;
    // A failed thread insert rolls back the session, not the preexisting workspace.
    store
        .create_workspace(workspace_record("workspace"))
        .await?;
    let inspection = rusqlite::Connection::open(&path)?;
    inspection.execute_batch("CREATE TRIGGER reject_thread BEFORE INSERT ON threads BEGIN SELECT RAISE(ABORT, 'injected failure'); END;")?;
    assert!(
        store
            .create_session(new_session("workspace"))
            .await
            .is_err()
    );
    assert!(store.get_workspace("workspace").await?.is_some());
    for table in ["sessions", "threads"] {
        let count: i64 =
            inspection.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })?;
        assert_eq!(count, 0);
    }
    inspection.execute_batch("DROP TRIGGER reject_thread;")?;
    let session = store.create_session(new_session("workspace")).await?;
    assert!(
        store
            .create_session(new_session("workspace"))
            .await
            .is_err()
    );
    assert_eq!(store.list_threads(&session.id).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn concurrent_batches_are_atomic_and_sessions_are_isolated() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("sessions.sqlite");
    let first = SqliteStore::open(&path).await?;
    let second = SqliteStore::open(&path).await?;
    first.create_workspace(workspace_record("a")).await?;
    second.create_workspace(workspace_record("b")).await?;
    let a = first.create_session(new_session("a")).await?;
    let b = second.create_session(new_session("b")).await?;
    let thread = first.list_threads(&a.id).await?.remove(0).id;
    let other_thread = second.list_threads(&b.id).await?.remove(0).id;
    let barrier = Arc::new(Barrier::new(11));
    let mut tasks = Vec::new();
    for batch in 0..10 {
        let store = if batch % 2 == 0 {
            first.clone()
        } else {
            second.clone()
        };
        let thread = thread.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            store
                .append_events(
                    &thread,
                    (0..5)
                        .map(|item| native(json!({"batch": batch, "item": item})))
                        .collect(),
                )
                .await
        }));
    }
    barrier.wait().await;
    for task in tasks {
        let committed = task.await??;
        assert_eq!(committed.len(), 5);
        for pair in committed.windows(2) {
            assert_eq!(pair[1].cursor, pair[0].cursor + 1);
        }
    }
    let events = first.read_events(&thread, 0, 100).await?;
    assert_eq!(events.len(), 50);
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.cursor, index as u64 + 1);
        assert_eq!(event.thread_id, thread);
    }
    for batch in events.chunks_exact(5) {
        let natives: Vec<_> = batch
            .iter()
            .map(|event| event.native.clone().unwrap())
            .collect();
        for (index, event) in natives.iter().enumerate() {
            assert_eq!(event["batch"], natives[0]["batch"]);
            assert_eq!(event["item"], index);
        }
    }
    let page = second.read_events(&thread, 7, 3).await?;
    assert_eq!(
        page.iter().map(|event| event.cursor).collect::<Vec<_>>(),
        [8, 9, 10]
    );
    assert!(first.read_events(&thread, 0, 0).await?.is_empty());
    assert!(first.read_events(&thread, u64::MAX, 100).await?.is_empty());
    assert!(first.append_events(&thread, vec![]).await?.is_empty());
    assert!(second.read_events(&other_thread, 0, 100).await?.is_empty());
    assert_eq!(
        second
            .append_events(&other_thread, vec![native(json!("independent"))])
            .await?[0]
            .cursor,
        1
    );
    Ok(())
}

#[tokio::test]
async fn in_memory_temporary_and_uri_databases_are_rejected() -> Result<()> {
    for name in [":memory:", "", "file:sessions.sqlite?mode=memory"] {
        let error = SqliteStore::open(name).await.err().expect("rejected");
        assert!(error.to_string().contains("Use a SQLite file path"));
    }
    Ok(())
}

#[tokio::test]
async fn missing_records_do_not_silently_succeed() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = SqliteStore::open(directory.path().join("sessions.sqlite")).await?;
    assert!(store.get_session("missing").await?.is_none());
    assert!(store.get_thread("missing").await?.is_none());
    assert!(store.get_workspace("missing").await?.is_none());
    assert!(store.create_session(new_session("missing")).await.is_err());
    assert!(
        store
            .add_thread("missing", new_thread("native"))
            .await
            .is_err()
    );
    assert!(store.list_threads("missing").await.is_err());
    assert!(store.close_session("missing").await.is_err());
    assert!(store.append_events("missing", vec![]).await.is_err());
    assert!(store.read_events("missing", 0, 0).await.is_err());
    assert!(
        store
            .set_workspace_state("missing", WorkspaceState::Live)
            .await
            .is_err()
    );
    assert!(
        store
            .commit_workspace_checkpoint(
                "missing",
                CheckpointSlot::One,
                CheckpointKind::Hibernate,
                1,
                None
            )
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn failed_event_batch_leaves_no_partial_events() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("sessions.sqlite");
    let store = SqliteStore::open(&path).await?;
    store
        .create_workspace(workspace_record("workspace"))
        .await?;
    let session = store.create_session(new_session("workspace")).await?;
    let thread = store.list_threads(&session.id).await?.remove(0).id;
    store
        .append_events(&thread, vec![native(json!("original"))])
        .await?;

    let inspection = rusqlite::Connection::open(&path)?;
    inspection.execute_batch("CREATE TRIGGER reject_event BEFORE INSERT ON events WHEN NEW.cursor = 3 BEGIN SELECT RAISE(ABORT, 'injected failure'); END;")?;
    assert!(
        store
            .append_events(
                &thread,
                vec![native(json!("partial")), native(json!("failure"))]
            )
            .await
            .is_err()
    );
    let events = store.read_events(&thread, 0, 10).await?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].native, Some(json!("original")));

    inspection.execute_batch("DROP TRIGGER reject_event;")?;
    let committed = store
        .append_events(&thread, vec![native(json!("retry"))])
        .await?;
    assert_eq!(committed[0].cursor, 2);
    Ok(())
}

fn recorded_tool(command: &str) -> haas::tools::WorkspaceOperation {
    haas::tools::WorkspaceOperation::Shell(haas::tools::Shell {
        command: command.into(),
        options: Default::default(),
    })
}

#[tokio::test]
async fn workspace_tools_are_durable_and_commit_exactly() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("tools.sqlite");
    let database = Database::new(SqliteStore::open(&path).await?);
    database.create_workspace(workspace_record("tools")).await?;
    let session = database.create_session(new_session("tools")).await?;
    let mut workspace = database
        .workspace(&session.record().workspace_id)
        .await?
        .unwrap();
    let thread = session.threads().await?.remove(0);
    let first_call = recorded_tool("echo first");
    let first = workspace
        .append_tool_call(
            first_call.clone(),
            analyze(&first_call),
            invocations::request(&thread, first_call.clone())
                .await?
                .invocation_id,
        )
        .await?;
    let second_call = recorded_tool("echo second");
    let second = workspace
        .append_tool_call(
            second_call.clone(),
            analyze(&second_call),
            invocations::request(&thread, second_call.clone())
                .await?
                .invocation_id,
        )
        .await?;
    assert_eq!((first.number, second.number), (1, 2));
    assert_eq!(workspace.checkpoint().await?, None);
    let checkpoint = workspace
        .commit_checkpoint(
            CheckpointSlot::One,
            CheckpointKind::Hibernate,
            1,
            Some(second.number),
        )
        .await?;
    assert_eq!(
        checkpoint,
        WorkspaceCheckpoint {
            slot: CheckpointSlot::One,
            kind: CheckpointKind::Hibernate,
            generation: 1,
            through: first.number,
        }
    );
    assert_eq!(workspace.record().state, WorkspaceState::Swapped);
    workspace.set_state(WorkspaceState::Live).await?;
    let checkpoint = workspace
        .commit_checkpoint(CheckpointSlot::Two, CheckpointKind::Persist, 2, None)
        .await?;
    assert_eq!(checkpoint.kind, CheckpointKind::Persist);
    assert_eq!(checkpoint.through, second.number);
    assert_eq!(workspace.checkpoint().await?, Some(checkpoint));
    assert_eq!(workspace.record().state, WorkspaceState::Live);
    assert!(workspace.set_state(WorkspaceState::Swapped).await.is_err());

    let records = inspect::tool_calls(&path, "tools")?;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].call, first.call);
    assert_eq!(records[0].analysis, first.analysis);
    assert_eq!(records[1].call, second.call);

    let reopened_store = SqliteStore::open(&path).await?;
    let reopened = Database::new(reopened_store.clone());
    let third = recorded_tool("third");
    assert_eq!(
        reopened
            .workspace("tools")
            .await?
            .unwrap()
            .append_tool_call(
                third.clone(),
                analyze(&third),
                invocations::request(&thread, third.clone())
                    .await?
                    .invocation_id
            )
            .await?
            .number,
        3
    );
    let missing = recorded_tool("no");
    assert!(
        reopened_store
            .append_tool_call(
                "missing",
                missing.clone(),
                analyze(&missing),
                invocations::request(&thread, missing.clone())
                    .await?
                    .invocation_id
            )
            .await
            .is_err()
    );

    Ok(())
}

#[tokio::test]
async fn unknown_checkpoint_slot_or_kind_is_rejected() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("checkpoints.sqlite");
    let database = Database::new(SqliteStore::open(&path).await?);
    database
        .create_workspace(workspace_record("workspace"))
        .await?;
    let mut workspace = database.workspace("workspace").await?.unwrap();
    workspace
        .commit_checkpoint(CheckpointSlot::One, CheckpointKind::Persist, 1, None)
        .await?;

    let inspection = rusqlite::Connection::open(&path)?;
    inspection.execute_batch("PRAGMA ignore_check_constraints = ON")?;
    for (update, expected) in [
        (
            "UPDATE workspaces SET kind = 'bogus'",
            "Invalid checkpoint kind: bogus",
        ),
        (
            "UPDATE workspaces SET kind = 'persist', current_slot = 3",
            "Invalid checkpoint slot: 3",
        ),
    ] {
        inspection.execute_batch(update)?;
        let error = workspace.checkpoint().await.unwrap_err();
        assert!(format!("{error:#}").contains(expected), "{error:#}");
    }

    Ok(())
}

#[tokio::test]
async fn pending_tool_calls_are_accepted_calls_above_the_checkpoint() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("tools.sqlite");
    let database = Database::new(SqliteStore::open(&path).await?);
    database.create_workspace(workspace_record("tools")).await?;
    let thread = invocations::thread(&database, "tools").await?;
    let mut workspace = database.workspace("tools").await?.unwrap();
    let mut numbers = Vec::new();
    for command in ["one", "two", "three"] {
        let call = recorded_tool(command);
        let request = invocations::request(&thread, call.clone()).await?;
        numbers.push(
            workspace
                .append_tool_call(call.clone(), analyze(&call), request.invocation_id)
                .await?
                .number,
        );
    }
    assert!(workspace.pending_tool_calls().await?.is_empty());

    workspace.accept_tool_call(numbers[0]).await?;
    workspace.accept_tool_call(numbers[2]).await?;
    assert!(workspace.accept_tool_call(99).await.is_err());
    let pending = workspace.pending_tool_calls().await?;
    assert_eq!(
        pending.iter().map(|call| call.number).collect::<Vec<_>>(),
        [numbers[0], numbers[2]]
    );
    assert_eq!(pending[1].call, recorded_tool("three"));

    workspace
        .commit_checkpoint(
            CheckpointSlot::One,
            CheckpointKind::Persist,
            1,
            Some(numbers[2]),
        )
        .await?;
    let pending = workspace.pending_tool_calls().await?;
    assert_eq!(
        pending.iter().map(|call| call.number).collect::<Vec<_>>(),
        [numbers[2]]
    );
    workspace
        .commit_checkpoint(CheckpointSlot::Two, CheckpointKind::Persist, 2, None)
        .await?;
    assert!(workspace.pending_tool_calls().await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn tool_numbers_are_shared_across_writers_but_scoped_to_workspace() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("tools.sqlite");
    let first = SqliteStore::open(&path).await?;
    let second = SqliteStore::open(&path).await?;
    first.create_workspace(workspace_record("shared")).await?;
    first.create_workspace(workspace_record("other")).await?;
    let database = Database::new(first.clone());
    let shared_thread = invocations::thread(&database, "shared").await?;
    let other_thread = invocations::thread(&database, "other").await?;
    let mut requests = Vec::new();
    for index in 0..20 {
        requests.push(
            invocations::request(&shared_thread, recorded_tool(&format!("echo {index}"))).await?,
        );
    }
    let mut tasks = Vec::new();

    for (index, request) in requests.into_iter().enumerate() {
        let store = if index % 2 == 0 {
            first.clone()
        } else {
            second.clone()
        };
        tasks.push(tokio::spawn(async move {
            let operation = request.operation;
            store
                .append_tool_call(
                    "shared",
                    operation.clone(),
                    analyze(&operation),
                    request.invocation_id,
                )
                .await
        }));
    }

    let mut numbers = Vec::new();
    for task in tasks {
        numbers.push(task.await??.number);
    }
    numbers.sort_unstable();
    assert_eq!(numbers, (1..=20).collect::<Vec<_>>());
    let other = recorded_tool("echo other");
    assert_eq!(
        first
            .append_tool_call(
                "other",
                other.clone(),
                analyze(&other),
                invocations::request(&other_thread, other.clone())
                    .await?
                    .invocation_id
            )
            .await?
            .number,
        1
    );
    assert_eq!(inspect::tool_calls(&path, "shared")?.len(), 20);

    Ok(())
}

fn workspace_record(id: &str) -> WorkspaceRecord {
    WorkspaceRecord {
        id: id.into(),
        state: WorkspaceState::Live,
    }
}

fn requested(call_id: &str, args: Value) -> NewEvent {
    NewEvent {
        event: Some(Event::ToolRequested {
            call_id: call_id.into(),
            message_id: "message".into(),
            tool: "bash".into(),
            origin: json!({"type":"local"}),
            args,
            preparation: None,
        }),
        native: None,
    }
}

#[tokio::test]
async fn tool_requests_are_unique_per_thread_and_call() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("invocations.sqlite");
    let database = Database::new(SqliteStore::open(&path).await?);
    database
        .create_workspace(workspace_record("invocations"))
        .await?;
    let session = database.create_session(new_session("invocations")).await?;
    let thread = session.threads().await?.remove(0);
    let args = json!({"command":"head -n 2 file.txt"});
    let first = thread
        .append_events(vec![requested("call", args.clone())])
        .await?;
    assert!(
        thread
            .append_events(vec![requested("call", args.clone())])
            .await
            .is_err()
    );
    assert!(
        thread
            .append_events(vec![requested("call", json!({"command":"different"}))])
            .await
            .is_err()
    );
    let finished = NewEvent {
        event: Some(Event::ToolFinished {
            call_id: "call".into(),
            outcome: ToolInvocationOutcome::Completed {
                response: json!({"disposition":"passthrough"}),
            },
            workspace_call: None,
        }),
        native: None,
    };
    thread.append_events(vec![finished]).await?;

    let other = session.add_thread(new_thread("native-other")).await?;
    other.append_events(vec![requested("call", args)]).await?;

    let reopened = Database::new(SqliteStore::open(&path).await?);
    let stored = reopened
        .thread(thread.id())
        .await?
        .unwrap()
        .events(0, 10)
        .await?;
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0], first[0]);
    assert!(matches!(stored[1].event, Some(Event::ToolFinished { .. })));
    Ok(())
}
