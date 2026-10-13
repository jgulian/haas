use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;

use super::*;
use crate::harness::manager::new_entry;
use crate::{
    database::{
        Append, Commit, Consistency, Keyed, ModelCaller, NewEntry, ThreadLease, WorkspaceId,
    },
    harness::HarnessType,
    vm::DeviceConfig,
};

fn row(id: i64, entry: LogEntry) -> LogRow {
    LogRow {
        id: EventId(id),
        entry,
    }
}

fn event(id: i64, event: Event) -> LogRow {
    row(
        id,
        LogEntry::Log {
            event: Some(event),
            native: None,
        },
    )
}

fn input(id: i64, response: Response) -> LogRow {
    row(
        id,
        LogEntry::Response {
            response,
            responds_to: None,
        },
    )
}

fn text(id: i64, text: &str) -> LogRow {
    event(
        id,
        Event::Content {
            message_id: "m".into(),
            part_id: format!("p{id}"),
            kind: ContentKind::Text,
            text: text.into(),
        },
    )
}

fn finished(id: i64, outcome: TurnOutcome) -> LogRow {
    event(id, Event::TurnFinished { outcome })
}

fn user(id: i64) -> LogRow {
    input(
        id,
        Response::UserMessage {
            text: "go".into(),
            idempotency_key: None,
        },
    )
}

#[test]
fn a_status_comes_from_the_thread_s_own_log() {
    // Input that starts a turn waits for the harness.
    assert_eq!(status(&[user(1)]), AgentStatus::Running);
    // A turn is open.
    let open = [user(1), event(2, Event::TurnStarted)];
    assert_eq!(status(&open), AgentStatus::Running);
    // The last assistant text is a completed turn's answer.
    let done = [
        user(1),
        event(2, Event::TurnStarted),
        text(3, "Looking."),
        text(4, "Found it."),
        finished(5, TurnOutcome::Completed),
    ];
    assert_eq!(
        status(&done),
        AgentStatus::Completed(Some("Found it.".into()))
    );
    let failed = [
        user(1),
        event(2, Event::TurnStarted),
        finished(
            3,
            TurnOutcome::Failed {
                message: "Overloaded".into(),
            },
        ),
    ];
    assert_eq!(status(&failed), AgentStatus::Errored("Overloaded".into()));
    let interrupted = [
        user(1),
        event(2, Event::TurnStarted),
        finished(3, TurnOutcome::Interrupted { reason: None }),
    ];
    assert_eq!(status(&interrupted), AgentStatus::Interrupted);
    // A message that starts no turn leaves a finished thread finished.
    let mut noted = done.to_vec();
    noted.push(input(
        6,
        Response::Agent(AgentResponse::Message {
            from: ThreadId(1),
            text: "FYI".into(),
            start_turn: false,
        }),
    ));
    assert_eq!(
        status(&noted),
        AgentStatus::Completed(Some("Found it.".into()))
    );
}

/// A database with one workspace and a claimed parent thread that has a message.
async fn parent() -> (TempDir, Database, WorkspaceId, ThreadLease) {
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
        harness: HarnessType::Codex,
        system_prompt: Some("Be brief.".into()),
        available_tools: json!([{ "name": "lookup" }]),
        metadata: ThreadMetadata {
            model: "gpt-5".into(),
            name: None,
            agent: None,
            reasoning_effort: Some("high".into()),
            forked_through: None,
            depth: 0,
            model_calls: ModelCaller::Harness,
        },
    };
    let Some(Keyed::Created(thread)) = database.create_thread(&thread, None).await.unwrap() else {
        unreachable!("the workspace is alive");
    };
    let message = json!({ "type": "user_message", "text": "hi" });
    let Append::Appended(_) = database
        .append_response(thread, None, &message)
        .await
        .unwrap()
    else {
        unreachable!("the thread is alive");
    };
    let lease = database
        .claim_thread("test", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    (directory, database, workspace, lease)
}

/// Commits `request` for the lease's thread after everything in its log, and returns its event
/// ID.
async fn ask(database: &Database, lease: &ThreadLease, request: &AgentRequest) -> EventId {
    let thread = lease.thread().id;
    let log = read_stored(database, thread, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    let entry = new_entry(&LogEntry::Request {
        request: Request::Agent(request.clone()),
        native: Value::Null,
    })
    .unwrap();
    match lease
        .commit(log.last().unwrap().id, vec![entry], false)
        .await
        .unwrap()
    {
        Commit::Committed { ids, .. } => ids[0],
        other => panic!("expected a commit, got {other:?}"),
    }
}

/// The agent answer to `request` in `thread`'s log, if there is one.
async fn answer_to(
    database: &Database,
    thread: ThreadId,
    request: EventId,
) -> Option<AgentResponse> {
    let log = read_stored(database, thread, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    log.into_iter().find_map(|row| match row.entry {
        LogEntry::Response {
            response: Response::Agent(answer),
            responds_to: Some(id),
        } if id == request => Some(answer),
        _ => None,
    })
}

fn notices(log: &[LogRow]) -> Vec<AgentState> {
    log.iter()
        .filter_map(|row| match &row.entry {
            LogEntry::Response {
                response: Response::Agent(AgentResponse::Notify(state)),
                ..
            } => Some(state.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn subagent_requests_reach_the_child_and_answer_the_parent() {
    let (_directory, database, workspace, lease) = parent().await;
    let parent = lease.thread().id;
    let mut answerer = Answerer::default();

    // A spawn creates the child with the spawn's metadata, or else the parent's.
    let spawn = AgentRequest::Spawn(AgentSpawn {
        prompt: "Find it".into(),
        name: Some("Ada".into()),
        agent_type: Some("explore".into()),
        fork: Default::default(),
        model: Some("gpt-5-mini".into()),
        reasoning_effort: None,
    });
    let id = ask(&database, &lease, &spawn).await;
    answerer.poll(&database).await.unwrap();
    let Some(AgentResponse::Spawned { thread: child }) = answer_to(&database, parent, id).await
    else {
        panic!("a spawn is answered with its child");
    };
    let record = database.thread(child).await.unwrap().unwrap();
    assert_eq!(record.parent_thread_id, Some(parent));
    assert_eq!(record.workspace_id, workspace);
    assert_eq!(record.system_prompt.as_deref(), Some("Be brief."));
    assert_eq!(record.available_tools, json!([{ "name": "lookup" }]));
    assert_eq!(
        record.metadata,
        ThreadMetadata {
            model: "gpt-5-mini".into(),
            name: Some("Ada".into()),
            agent: Some("explore".into()),
            reasoning_effort: Some("high".into()),
            forked_through: None,
            depth: 1,
            model_calls: ModelCaller::Harness,
        }
    );
    let child_log = read_stored(&database, child, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        child_log[0].entry,
        LogEntry::Response {
            response: Response::UserMessage {
                text: "Find it".into(),
                idempotency_key: None,
            },
            responds_to: None,
        }
    );

    // A message reaches the child; the answer names the child's state before it.
    let message = AgentRequest::Interact {
        thread: child,
        input: AgentInput::Message {
            text: "More".into(),
            start_turn: true,
        },
    };
    let id = ask(&database, &lease, &message).await;
    answerer.poll(&database).await.unwrap();
    let Some(AgentResponse::Interacted {
        previous,
        message: Some(written),
    }) = answer_to(&database, parent, id).await
    else {
        panic!("a message is answered with the message's ID");
    };
    assert_eq!(previous, AgentStatus::Running);
    let child_log = read_stored(&database, child, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    assert!(child_log.iter().any(|row| row.id == written
        && matches!(
            &row.entry,
            LogEntry::Response {
                response: Response::Agent(AgentResponse::Message { from, .. }),
                ..
            } if *from == parent
        )));

    // A wait on the running child times out.
    let wait = AgentRequest::Wait {
        threads: vec![child],
        timeout_ms: Some(0),
    };
    let id = ask(&database, &lease, &wait).await;
    answerer.poll(&database).await.unwrap();
    assert_eq!(
        answer_to(&database, parent, id).await,
        Some(AgentResponse::Waited {
            updates: Vec::new(),
            timed_out: true,
        })
    );

    // A wait without a timeout answers once the child's turn completes, and the parent is told.
    let wait = AgentRequest::Wait {
        threads: vec![child],
        timeout_ms: None,
    };
    let id = ask(&database, &lease, &wait).await;
    answerer.poll(&database).await.unwrap();
    assert_eq!(answer_to(&database, parent, id).await, None);
    let child_lease = database
        .claim_thread("child", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child_lease.thread().id, child);
    let turn = |event: Event| NewEntry::Log(json!({ "event": event, "native": null }));
    let finished = Event::TurnFinished {
        outcome: TurnOutcome::Completed,
    };
    child_lease
        .commit(
            child_log.last().unwrap().id,
            vec![turn(Event::TurnStarted), turn(finished)],
            true,
        )
        .await
        .unwrap();
    answerer.poll(&database).await.unwrap();
    let completed = AgentState {
        thread: child,
        name: Some("Ada".into()),
        status: AgentStatus::Completed(None),
    };
    assert_eq!(
        answer_to(&database, parent, id).await,
        Some(AgentResponse::Waited {
            updates: vec![completed.clone()],
            timed_out: false,
        })
    );
    let parent_log = read_stored(&database, parent, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(notices(&parent_log), vec![completed.clone()]);

    // A restarted answerer recounts the child's turns and tells the parent nothing twice.
    let mut restarted = Answerer::default();
    restarted.poll(&database).await.unwrap();
    let parent_log = read_stored(&database, parent, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(notices(&parent_log), [completed]);

    // A close is the parent's view: the child shows closed in the list.
    let close = AgentRequest::Interact {
        thread: child,
        input: AgentInput::Close,
    };
    let id = ask(&database, &lease, &close).await;
    answerer.poll(&database).await.unwrap();
    assert!(answer_to(&database, parent, id).await.is_some());
    let id = ask(&database, &lease, &AgentRequest::List).await;
    answerer.poll(&database).await.unwrap();
    assert_eq!(
        answer_to(&database, parent, id).await,
        Some(AgentResponse::Listed {
            agents: vec![AgentState {
                thread: child,
                name: Some("Ada".into()),
                status: AgentStatus::Closed,
            }],
        })
    );
}

#[tokio::test]
async fn a_forked_child_starts_from_its_parent_s_finished_turns_without_notices_for_them() {
    let (_directory, database, _workspace, lease) = parent().await;
    let parent = lease.thread().id;
    let log = read_stored(&database, parent, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    let turn = |event: Event| NewEntry::Log(json!({ "event": event, "native": null }));
    let finished = Event::TurnFinished {
        outcome: TurnOutcome::Completed,
    };
    lease
        .commit(
            log.last().unwrap().id,
            vec![turn(Event::TurnStarted), turn(finished)],
            false,
        )
        .await
        .unwrap();
    let mut answerer = Answerer::default();

    let spawn = AgentRequest::Spawn(AgentSpawn {
        prompt: "Help".into(),
        name: None,
        agent_type: None,
        fork: Fork::All,
        model: None,
        reasoning_effort: None,
    });
    let id = ask(&database, &lease, &spawn).await;
    answerer.poll(&database).await.unwrap();
    let Some(AgentResponse::Spawned { thread: child }) = answer_to(&database, parent, id).await
    else {
        panic!("a fork is answered with its child");
    };

    // The child has the parent's message and finished turn, then the spawn's prompt.
    let parent_log = read_stored(&database, parent, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    let child_log = read_stored(&database, child, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(child_log[..3], parent_log[..3]);
    assert_eq!(
        child_log[3].entry,
        LogEntry::Response {
            response: Response::UserMessage {
                text: "Help".into(),
                idempotency_key: None,
            },
            responds_to: None,
        }
    );
    let record = database.thread(child).await.unwrap().unwrap();
    assert_eq!(record.metadata.forked_through, Some(parent_log[2].id));

    // The copied turn is the parent's, so the parent hears nothing about it.
    answerer.poll(&database).await.unwrap();
    Answerer::default().poll(&database).await.unwrap();
    let parent_log = read_stored(&database, parent, EventId(0))
        .await
        .unwrap()
        .into_iter()
        .map(|row| log_row(row).unwrap())
        .collect::<Vec<_>>();
    assert!(notices(&parent_log).is_empty());
}
