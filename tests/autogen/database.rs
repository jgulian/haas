#[path = "support/invocations.rs"]
mod invocations;

use haas::harness::{Event, HarnessType};
use std::sync::Arc;

use anyhow::Result;
use haas::database::*;
use haas::tools::analyze;
use serde_json::json;
use tokio::sync::Barrier;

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
        first_thread: new_thread("native-first"),
    }
}

#[tokio::test]
async fn handles_and_records_survive_reopening() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("sessions.sqlite");
    let session_id;
    let thread_id;
    {
        let database = Database::new(Arc::new(SqliteStore::open(&path).await?));
        database
            .create_workspace(workspace_record("workspace"))
            .await?;
        let session = database.create_session(new_session("workspace")).await?;
        session_id = session.id().to_owned();
        let initial = session.threads().await?;
        assert_eq!(initial.len(), 1);
        assert_eq!(
            initial[0].record().await?.unwrap().status,
            ThreadStatus::Active
        );
        let parent_thread_id = initial[0].id().to_owned();
        initial[0].set_status(ThreadStatus::Inactive).await?;

        let thread = session
            .add_thread(ThreadRecord {
                parent_thread_id: Some(parent_thread_id.clone()),
                ..new_thread("native-second")
            })
            .await?;
        thread_id = thread.id().to_owned();
        thread
            .append_events(vec![json!({"type": "text", "text": "hello"})])
            .await?;
        thread.set_status(ThreadStatus::Failed).await?;
        let workspace = session.workspace().await?.unwrap();
        workspace
            .set_state(WorkspaceState::Swapped {
                path: "snapshots/workspace".into(),
            })
            .await?;
    }

    let database = Database::new(Arc::new(SqliteStore::open(&path).await?));
    let session = database.session(&session_id).await?.unwrap();
    let threads = session.threads().await?;
    assert_eq!(threads.len(), 2);
    assert_eq!(
        threads[0].record().await?.unwrap().status,
        ThreadStatus::Inactive
    );
    let thread = database.thread(&thread_id).await?.unwrap();
    let record = thread.record().await?.unwrap();
    assert_eq!(record.session_id, session_id);
    assert_eq!(record.parent_thread_id.as_deref(), Some(threads[0].id()));
    assert_eq!(record.harness_type, HarnessType::OpenCode);
    assert_eq!(record.harness_thread_id, "native-second");
    assert_eq!(record.status, ThreadStatus::Failed);
    assert_eq!(
        thread.events(0, 10).await?[0].data,
        json!({"type": "text", "text": "hello"})
    );
    let workspace = session.workspace().await?.unwrap();
    assert_eq!(
        workspace.record().await?.unwrap().state,
        WorkspaceState::Swapped {
            path: "snapshots/workspace".into()
        }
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
    let store = Arc::new(SqliteStore::open(":memory:").await?);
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
                        .map(|item| json!({"batch": batch, "item": item}))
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
        for (index, event) in batch.iter().enumerate() {
            assert_eq!(event.data["batch"], batch[0].data["batch"]);
            assert_eq!(event.data["item"], index);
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
            .append_events(&other_thread, vec![json!("independent")])
            .await?[0]
            .cursor,
        1
    );
    Ok(())
}

#[tokio::test]
async fn missing_records_do_not_silently_succeed() -> Result<()> {
    let store = SqliteStore::open(":memory:").await?;
    assert!(store.get_session("missing").await?.is_none());
    assert!(store.get_thread("missing").await?.is_none());
    assert!(store.get_workspace("missing").await?.is_none());
    assert!(
        store
            .add_thread("missing", new_thread("native"))
            .await
            .is_err()
    );
    assert!(store.list_threads("missing").await.is_err());
    assert!(
        store
            .set_thread_status("missing", ThreadStatus::Failed)
            .await
            .is_err()
    );
    assert!(store.append_events("missing", vec![]).await.is_err());
    assert!(store.read_events("missing", 0, 0).await.is_err());
    assert!(
        store
            .set_workspace_state("missing", WorkspaceState::Live)
            .await
            .is_err()
    );
    assert!(store.commit_tool_call("missing", 1).await.is_err());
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
        .append_events(&thread, vec![json!("original")])
        .await?;

    let inspection = rusqlite::Connection::open(&path)?;
    inspection.execute_batch("CREATE TRIGGER reject_event BEFORE INSERT ON events WHEN NEW.cursor = 3 BEGIN SELECT RAISE(ABORT, 'injected failure'); END;")?;
    assert!(
        store
            .append_events(&thread, vec![json!("partial"), json!("failure")])
            .await
            .is_err()
    );
    let events = store.read_events(&thread, 0, 10).await?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].data, json!("original"));

    inspection.execute_batch("DROP TRIGGER reject_event;")?;
    let committed = store.append_events(&thread, vec![json!("retry")]).await?;
    assert_eq!(committed[0].cursor, 2);
    Ok(())
}

#[tokio::test]
async fn compaction_notification_preserves_prior_history() -> Result<()> {
    let store = SqliteStore::open(":memory:").await?;
    store
        .create_workspace(workspace_record("workspace"))
        .await?;
    let session = store.create_session(new_session("workspace")).await?;
    let thread = store.list_threads(&session.id).await?.remove(0).id;
    let compacted = Event::Compacted;
    store
        .append_events(
            &thread,
            vec![
                json!({"old":"history"}),
                serde_json::to_value(&compacted)?,
                json!({"new":"message"}),
            ],
        )
        .await?;

    let events = store.read_events(&thread, 0, 10).await?;
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].data, json!({"old":"history"}));
    assert_eq!(
        serde_json::from_value::<Event>(events[1].data.clone())?,
        compacted
    );
    let later = store.read_events(&thread, events[1].cursor, 10).await?;
    assert_eq!(later.len(), 1);
    assert_eq!(later[0].data, json!({"new":"message"}));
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
    let database = Database::new(Arc::new(SqliteStore::open(&path).await?));
    database.create_workspace(workspace_record("tools")).await?;
    let session = database.create_session(new_session("tools")).await?;
    let workspace = session.workspace().await?.unwrap();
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
    assert!(!first.committed && !second.committed);
    workspace.commit_tool_call(first.number).await?;
    workspace.commit_tool_call(first.number).await?;

    let reopened = SqliteStore::open(&path).await?;
    let records = reopened.read_tool_calls("tools", 0, 10).await?;
    assert_eq!(records[0].call, first.call);
    assert_eq!(records[0].analysis, first.analysis);
    assert_eq!(records[0].analysis.version().get(), 1);
    assert!(records[0].committed);
    assert!(!records[1].committed);
    assert_eq!(records[1].call, second.call);
    assert_eq!(reopened.read_tool_calls("tools", 1, 1).await?, records[1..]);
    assert!(reopened.read_tool_calls("tools", 0, 0).await?.is_empty());
    let third = recorded_tool("third");
    assert_eq!(
        reopened
            .append_tool_call(
                "tools",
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
        reopened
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
    assert!(reopened.read_tool_calls("missing", 0, 1).await.is_err());
    assert!(reopened.commit_tool_call("tools", 100).await.is_err());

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
    let database = Database::new(Arc::new(first.clone()));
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
    assert_eq!(first.read_tool_calls("shared", 0, 100).await?.len(), 20);

    Ok(())
}

fn workspace_record(id: &str) -> WorkspaceRecord {
    WorkspaceRecord {
        id: id.into(),
        state: WorkspaceState::Live,
    }
}

#[tokio::test]
async fn session_requires_existing_workspace() -> Result<()> {
    let store = SqliteStore::open(":memory:").await?;
    assert!(store.create_session(new_session("missing")).await.is_err());
    assert!(store.get_workspace("missing").await?.is_none());
    Ok(())
}

#[tokio::test]
async fn invocations_are_inserted_prepared_or_rejected() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("invocations.sqlite");
    let database = Database::new(Arc::new(SqliteStore::open(&path).await?));
    database
        .create_workspace(workspace_record("invocations"))
        .await?;
    let session = database.create_session(new_session("invocations")).await?;
    let thread = session.threads().await?.remove(0);
    let input = ToolInvocationInput {
        call_id: "call".into(),
        message_id: "message".into(),
        tool: "bash".into(),
        origin: json!({"type":"local"}),
        args: json!({"command":"head -n 2 file.txt"}),
    };
    let operation = haas::tools::WorkspaceOperation::Shell(haas::tools::Shell {
        command: "head -n 2 file.txt".into(),
        options: Default::default(),
    });
    let preparation = ToolInvocationPreparation::Workspace {
        operation: operation.clone(),
    };
    let start = ToolInvocationStart::Prepared(preparation.clone());
    let invocation = thread
        .insert_tool_invocation(input.clone(), start.clone())
        .await?;
    assert_eq!(invocation.preparation, Some(preparation.clone()));
    assert!(invocation.outcome.is_none());
    assert!(
        thread
            .insert_tool_invocation(input.clone(), start.clone())
            .await
            .is_err()
    );
    let mut conflicting = input.clone();
    conflicting.args = json!({"command":"different"});
    assert!(
        thread
            .insert_tool_invocation(conflicting, start)
            .await
            .is_err()
    );

    let reopened = Database::new(Arc::new(SqliteStore::open(&path).await?));
    let persisted = reopened.thread(thread.id()).await?.unwrap();
    assert_eq!(
        persisted.tool_invocations().await?,
        vec![invocation.clone()]
    );
    let completed = ToolInvocationOutcome::Completed {
        response: json!({"disposition":"handled","result":{"output":"lines"}}),
    };
    let record = persisted.tool_invocations().await?.remove(0);
    assert_eq!(record.input, input);
    assert_eq!(record.preparation, Some(preparation));
    assert_eq!(record.outcome, None);

    let workspace = reopened.workspace("invocations").await?.unwrap();
    assert!(
        workspace
            .append_tool_call(
                operation.clone(),
                analyze(&operation),
                "missing-invocation".into()
            )
            .await
            .is_err()
    );
    let admitted = workspace
        .append_tool_call(
            operation.clone(),
            analyze(&operation),
            invocation.id.clone(),
        )
        .await?;
    assert!(!admitted.committed);
    assert!(admitted.analysis.recognized_operation().is_some());
    assert_eq!(
        admitted.call, operation,
        "A recognized optimization must not replace the original operation"
    );
    workspace.commit_tool_call(admitted.number).await?;
    reopened
        .finish_tool_invocation(&invocation.id, completed.clone())
        .await?;
    assert!(
        reopened
            .finish_tool_invocation(
                &invocation.id,
                ToolInvocationOutcome::Failed {
                    http_status: 502,
                    error: "late error".into()
                }
            )
            .await
            .is_err()
    );
    assert_eq!(
        persisted.tool_invocations().await?[0].outcome,
        Some(completed)
    );
    assert!(workspace.tool_calls(0, 10).await?[0].committed);

    let other = session.add_thread(new_thread("native-other")).await?;
    let other_invocation = other
        .insert_tool_invocation(
            input,
            ToolInvocationStart::Rejected {
                http_status: 501,
                error: "Unsupported tool".into(),
            },
        )
        .await?;
    assert_ne!(other_invocation.id, invocation.id);
    assert_eq!(other_invocation.preparation, None);
    let failed = ToolInvocationOutcome::Failed {
        http_status: 501,
        error: "Unsupported tool".into(),
    };
    assert_eq!(other_invocation.outcome, Some(failed.clone()));
    let reopened = Database::new(Arc::new(SqliteStore::open(&path).await?));
    assert_eq!(
        reopened
            .thread(other.id())
            .await?
            .unwrap()
            .tool_invocations()
            .await?,
        vec![other_invocation.clone()]
    );
    assert!(
        database
            .finish_tool_invocation(&other_invocation.id, failed)
            .await
            .is_err()
    );
    Ok(())
}
