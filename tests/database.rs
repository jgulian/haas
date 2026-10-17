use std::{
    net::SocketAddr,
    num::NonZeroU16,
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

use anyhow::Result;
use haas::{
    database::{
        Append, ClientRequest, Commit, Consistency, Database, EntryType, EventId, Issuer, Keyed,
        LogRow, ModelCaller, NewEntry, SequenceIndex, Target, ThreadId, WorkspaceId,
        WorkspaceRecord, WorkspaceState,
    },
    harness::HarnessType,
    vm::{DeviceConfig, Resources, Usage},
};
use serde_json::{Value, json};
use sqlx::{AnyConnection, AssertSqlSafe, Connection, any::install_default_drivers, raw_sql};
use tempfile::TempDir;

#[path = "support/database.rs"]
mod shared;

use shared::{new_thread, request, workspace_thread};

const LEASE: Duration = Duration::from_secs(30);

/// A fresh, empty database, kept alive for the test by `_kept`.
struct TestDatabase {
    database: Database,
    name: &'static str,
    _kept: Kept,
}

/// What keeps a test database's storage, removing it once the test ends.
enum Kept {
    Sqlite { _directory: TempDir },
    Postgres { _created: Created },
}

/// A database this test run created on the Postgres server `server`, dropped with its open
/// connections when this is.
struct Created {
    server: String,
    name: String,
}

impl Drop for Created {
    fn drop(&mut self) {
        let (server, name) = (self.server.clone(), self.name.clone());
        // The test's runtime may be the one dropping this, so the drop runs on its own.
        let dropped = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(async {
                    let mut admin = AnyConnection::connect(&server).await?;
                    raw_sql(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
                        .execute(&mut admin)
                        .await?;
                    anyhow::Ok(())
                })
        })
        .join()
        .expect("dropping a test database doesn't panic");
        if let Err(error) = dropped
            && !std::thread::panicking()
        {
            panic!("Drop the test database {}: {error:#}", self.name);
        }
    }
}

/// A fresh SQLite file, and a fresh Postgres database when `HAAS_TEST_POSTGRES_URL` names a
/// server (for example `postgres://postgres@127.0.0.1:5432/postgres`).
async fn databases() -> Result<Vec<TestDatabase>> {
    let directory = tempfile::tempdir()?;
    let url = format!(
        "sqlite:{}?mode=rwc",
        directory.path().join("haas.sqlite").display()
    );
    let mut databases = vec![TestDatabase {
        database: Database::open(&url).await?,
        name: "sqlite",
        _kept: Kept::Sqlite {
            _directory: directory,
        },
    }];

    if let Ok(server) = std::env::var("HAAS_TEST_POSTGRES_URL") {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!(
            "haas_test_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        install_default_drivers();
        let mut admin = AnyConnection::connect(&server).await?;
        raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut admin)
            .await?;
        let created = Created {
            server: server.clone(),
            name: name.clone(),
        };
        let (base, _) = server.rsplit_once('/').expect("the URL names a database");
        databases.push(TestDatabase {
            database: Database::open(&format!("{base}/{name}")).await?,
            name: "postgres",
            _kept: Kept::Postgres { _created: created },
        });
    }

    Ok(databases)
}

/// The archive and consistency of the workspace most tests run on.
const ARCHIVE: Option<&str> = Some("workspaces/1/archive.tar.gz");
const MODEL_WAITS: Consistency = Consistency {
    model: true,
    external_tool: false,
    workspace: false,
};

async fn append(
    database: &Database,
    thread: ThreadId,
    responds_to: Option<EventId>,
    data: Value,
) -> Result<EventId> {
    match database.append_response(thread, responds_to, &data).await? {
        Append::Appended(id) => Ok(id),
        other => panic!("expected an append, got {other:?}"),
    }
}

fn committed(commit: Commit) -> Vec<EventId> {
    match commit {
        Commit::Committed { ids, .. } => ids,
        other => panic!("expected a commit, got {other:?}"),
    }
}

fn kinds(rows: &[LogRow]) -> Vec<(i64, EntryType, Option<i64>)> {
    rows.iter()
        .map(|row| {
            (
                row.event_id.0,
                row.entry_type,
                row.responds_to.map(|id| id.0),
            )
        })
        .collect()
}

#[tokio::test]
async fn only_sqlite_files_and_postgres_urls_open() {
    for (url, refusal) in [
        (
            "sqlite::memory:",
            "Use a SQLite file, not an in-memory database",
        ),
        (
            "sqlite:haas.sqlite?mode=memory",
            "Use a SQLite file, not an in-memory database",
        ),
        (
            "mysql://localhost/haas",
            "Unsupported database URL; use sqlite: or postgres:",
        ),
    ] {
        let Err(error) = Database::open(url).await else {
            panic!("{url} opened");
        };
        assert_eq!(error.to_string(), refusal, "{url}");
    }
}

#[tokio::test]
async fn workspaces_and_threads_round_trip_and_die() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;

        let record = database.workspace(workspace).await?.unwrap();
        assert_eq!(record.state, WorkspaceState::Requested, "{name}");
        assert_eq!(
            record.artifact_pointer.as_deref(),
            Some("workspaces/1/archive.tar.gz"),
            "{name}"
        );
        assert_eq!(record.checkpoint_pointer, None, "{name}");
        assert_eq!(
            record.consistency,
            Consistency {
                model: true,
                external_tool: false,
                workspace: false,
            },
            "{name}"
        );
        let record = database.thread(thread).await?.unwrap();
        assert!(record.alive, "{name}");
        assert_eq!(record.workspace_id, workspace, "{name}");
        assert_eq!(record.harness, HarnessType::OpenCode, "{name}");
        assert_eq!(
            record.available_tools,
            json!([{ "name": "echo" }]),
            "{name}"
        );

        database.mark_thread_dead(thread).await?;
        database.mark_thread_dead(thread).await?;
        database.mark_workspace_dead(workspace).await?;
        assert!(!database.thread(thread).await?.unwrap().alive, "{name}");
        assert_eq!(
            database.workspace(workspace).await?.unwrap().state,
            WorkspaceState::Dead,
            "{name}"
        );
        assert_eq!(
            database
                .append_response(thread, None, &json!("late"))
                .await?,
            Append::ThreadNotAlive,
            "{name}: a dead thread takes no responses"
        );
        assert_eq!(
            database
                .append_client_request(thread, &json!({ "tool": "client" }))
                .await?,
            ClientRequest::ThreadNotAlive,
            "{name}: a dead thread takes no client requests"
        );
        assert!(
            database.claim_thread("worker", LEASE).await?.is_none(),
            "{name}"
        );
        // The dead workspace is claimed once more, to clean it up.
        let lease = database
            .claim_workspace("worker", LEASE, |_| true)
            .await?
            .unwrap();
        assert_eq!(lease.workspace().state, WorkspaceState::Dead, "{name}");
        lease.mark_deleted().await?;
        assert!(
            database
                .claim_workspace("worker", LEASE, |_| true)
                .await?
                .is_none(),
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_claim_skips_workspaces_the_caller_does_not_admit() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let large = DeviceConfig {
            resources: Resources {
                cpus: NonZeroU16::new(8).unwrap(),
                ..Resources::default()
            },
            ..DeviceConfig::default()
        };
        let mut created = Vec::new();
        for devices in [&large, &DeviceConfig::default()] {
            let Keyed::Created(id) = database
                .create_workspace(None, None, devices, None, Consistency::default(), None)
                .await?
            else {
                panic!("{name}: a workspace without a key is always created");
            };
            created.push(id);
        }
        let fits = |workspace: &WorkspaceRecord| workspace.device_config.resources.cpus.get() <= 4;

        assert!(
            database
                .claim_workspace("worker", LEASE, |_| false)
                .await?
                .is_none(),
            "{name}: nothing admitted, nothing claimed"
        );
        let lease = database
            .claim_workspace("worker", LEASE, fits)
            .await?
            .unwrap();
        assert_eq!(
            lease.workspace().id,
            created[1],
            "{name}: the large one is skipped"
        );
        assert!(
            database
                .claim_workspace("other", LEASE, fits)
                .await?
                .is_none(),
            "{name}: the large one still waits"
        );
        let lease = database
            .claim_workspace("other", LEASE, |_| true)
            .await?
            .unwrap();
        assert_eq!(lease.workspace().id, created[0], "{name}");
    }

    Ok(())
}

#[tokio::test]
async fn work_flows_between_the_harness_and_the_workspace_through_the_tables() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        assert!(
            database.claim_thread("harness", LEASE).await?.is_none(),
            "{name}"
        );

        // A user message gives the harness work.
        let message = append(&database, thread, None, json!({ "user": "Echo hello" })).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert!(
            database.claim_thread("other", LEASE).await?.is_none(),
            "{name}"
        );
        let responses = database
            .read_log(thread, lease.consumed_through(), 100)
            .await?;
        assert_eq!(
            kinds(&responses),
            [(1, EntryType::Response, None)],
            "{name}"
        );

        let ids = committed(
            lease
                .commit(
                    message,
                    vec![
                        NewEntry::Log(json!({ "step": 1 })),
                        request(Target::Workspace, json!({ "tool": "echo" })),
                        request(Target::Client, json!({ "tool": "open" })),
                    ],
                    true,
                )
                .await?,
        );
        assert_eq!(ids, [EventId(2), EventId(3), EventId(4)], "{name}");
        assert!(
            database.claim_thread("harness", LEASE).await?.is_none(),
            "{name}"
        );

        // The workspace service takes the workspace request, and only that one.
        let workspace_lease = database
            .claim_workspace("workspace", LEASE, |_| true)
            .await?
            .unwrap();
        assert_eq!(workspace_lease.workspace().id, workspace, "{name}");
        let event = workspace_lease.next_event().await?.unwrap();
        assert_eq!(event.request, EventId(3), "{name}");
        assert_eq!(event.sequence_index, SequenceIndex(1), "{name}");
        assert_eq!(event.data, json!({ "tool": "echo" }), "{name}");
        let response = workspace_lease
            .respond(
                &event,
                &json!({ "output": "hello" }),
                Some(&json!({ "ms": 5 })),
                Some("workspaces/1/saves/1-2/manifest.json"),
                &Usage::default(),
            )
            .await?
            .unwrap();
        assert_eq!(response, EventId(5), "{name}");
        assert!(workspace_lease.next_event().await?.is_none(), "{name}");
        workspace_lease.release().await?;
        let record = database.workspace(workspace).await?.unwrap();
        assert_eq!(
            record.checkpoint_pointer.as_deref(),
            Some("workspaces/1/saves/1-2/manifest.json"),
            "{name}: the response commits with its save"
        );

        // The result is a response after the harness's last entry, so the thread has work again.
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(lease.consumed_through(), EventId(4), "{name}");
        let responses = database
            .read_log(thread, lease.consumed_through(), 100)
            .await?;
        assert_eq!(
            kinds(&responses),
            [(5, EntryType::Response, Some(3))],
            "{name}"
        );
        let log = database.read_log(thread, message, 100).await?;
        assert_eq!(
            kinds(&log),
            [
                (2, EntryType::Log, None),
                (3, EntryType::Request, None),
                (4, EntryType::Request, None),
                (5, EntryType::Response, Some(3)),
            ],
            "{name}"
        );
        assert_eq!(log[2].target, Some(Target::Client), "{name}");
        lease.release().await?;
    }

    Ok(())
}

#[tokio::test]
async fn a_clients_workspace_work_is_queued_in_order_but_never_work_for_the_harness() -> Result<()>
{
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (_, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, thread, None, json!({ "user": "Hi" })).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(
            database
                .append_client_request(thread, &json!({ "tool": "client" }))
                .await?,
            ClientRequest::Busy,
            "{name}: the harness is running a step"
        );
        let ids = committed(
            lease
                .commit(
                    message,
                    vec![
                        request(Target::Workspace, json!({ "tool": "harness" })),
                        request(Target::Client, json!({ "tool": "ask" })),
                    ],
                    true,
                )
                .await?,
        );
        let harness_request = ids[0];

        // While the harness waits on its client call, a client queues a request after the
        // harness's own.
        let ClientRequest::Queued(client_request) = database
            .append_client_request(thread, &json!({ "tool": "client" }))
            .await?
        else {
            panic!("{name}: a harness waiting on its client call takes a client's request");
        };
        let workspace_lease = database
            .claim_workspace("workspace", LEASE, |_| true)
            .await?
            .unwrap();
        for expected in [harness_request, client_request] {
            let event = workspace_lease.next_event().await?.unwrap();
            assert_eq!(event.request, expected, "{name}");
            workspace_lease
                .respond(
                    &event,
                    &json!({ "done": true }),
                    None,
                    None,
                    &Usage::default(),
                )
                .await?
                .unwrap();
        }
        workspace_lease.release().await?;

        // The harness's answer is work for it; the client's request and answer are not, and
        // don't move what the harness has consumed.
        let log = database.read_log(thread, message, 100).await?;
        let issuers: Vec<_> = log.iter().map(|row| row.issuer).collect();
        assert_eq!(
            issuers,
            [
                Issuer::Harness,
                Issuer::Harness,
                Issuer::Client,
                Issuer::Harness,
                Issuer::Client,
            ],
            "{name}"
        );
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(lease.consumed_through(), ids[1], "{name}");
        lease.release().await?;
    }

    Ok(())
}

#[tokio::test]
async fn a_response_must_answer_an_existing_request_once() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (_, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, thread, None, json!("hi")).await?;
        assert_eq!(
            database
                .append_response(thread, Some(EventId(99)), &json!("result"))
                .await?,
            Append::NotAnswerable,
            "{name}: no such request"
        );

        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        let ids = committed(
            lease
                .commit(message, vec![request(Target::Model, json!({}))], true)
                .await?,
        );
        append(&database, thread, Some(ids[0]), json!("result")).await?;
        assert_eq!(
            database
                .append_response(thread, Some(ids[0]), &json!("again"))
                .await?,
            Append::NotAnswerable,
            "{name}: one response per request"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_tunnel_is_reachable_only_through_the_lease_that_advertised_it() -> Result<()> {
    for TestDatabase { database, name, .. } in databases().await? {
        let (workspace, _) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let address = |port: u16| SocketAddr::from(([127, 0, 0, 1], port));
        let crashed = database
            .claim_workspace("crashed", Duration::from_millis(300), |_| true)
            .await?
            .unwrap();
        crashed.advertise_tunnel(address(7000)).await?;
        assert_eq!(
            database.workspace_tunnel(workspace).await?,
            Some(address(7000)),
            "{name}"
        );
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            database.workspace_tunnel(workspace).await?,
            None,
            "{name}: an expired lease advertises nothing"
        );

        let current = database
            .claim_workspace("current", LEASE, |_| true)
            .await?
            .unwrap();
        current.advertise_tunnel(address(7001)).await?;
        crashed.advertise_tunnel(address(7000)).await?;
        assert_eq!(
            database.workspace_tunnel(workspace).await?,
            Some(address(7001)),
            "{name}: a lost lease can't advertise"
        );
        current.release().await?;
        assert_eq!(
            database.workspace_tunnel(workspace).await?,
            None,
            "{name}: a released lease advertises nothing"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_taken_over_lease_can_no_longer_write() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (_, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, thread, None, json!("hi")).await?;

        // A worker that dies without releasing leaves the thread claimable once its lease
        // expires, even with no new responses.
        let crashed = database
            .claim_thread("crashed", Duration::from_millis(1))
            .await?
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let current = database.claim_thread("current", LEASE).await?.unwrap();

        assert!(!crashed.renew(LEASE).await?, "{name}");
        assert_eq!(
            crashed
                .commit(message, vec![NewEntry::Log(json!("stale"))], false)
                .await?,
            Commit::LeaseLost,
            "{name}"
        );
        crashed.release().await?;
        assert!(
            current.renew(LEASE).await?,
            "{name}: a stale release changes nothing"
        );
        let ids = committed(
            current
                .commit(message, vec![NewEntry::Log(json!("fresh"))], false)
                .await?,
        );
        assert_eq!(ids, [EventId(2)], "{name}");
    }

    Ok(())
}

#[tokio::test]
async fn a_rollback_deletes_speculative_work_and_fences_the_harness() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (_, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, thread, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        let first = committed(
            lease
                .commit(
                    message,
                    vec![request(Target::Workspace, json!({ "tool": "first" }))],
                    true,
                )
                .await?,
        );

        // The workspace answers speculatively and the harness moves on.
        let workspace = database
            .claim_workspace("workspace", LEASE, |_| true)
            .await?
            .unwrap();
        let event = workspace.next_event().await?.unwrap();
        let answered = Usage {
            cpu_ms: 900,
            memory_peak_bytes: 1 << 28,
            ..Usage::default()
        };
        let speculative = workspace
            .respond(&event, &json!("speculative"), None, None, &answered)
            .await?
            .unwrap();
        let id = workspace.workspace().id;
        assert_eq!(
            database.workspace_usage(id).await?,
            Some(answered),
            "{name}"
        );
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        let second = committed(
            lease
                .commit(
                    speculative,
                    vec![request(Target::Workspace, json!({ "tool": "second" }))],
                    false,
                )
                .await?,
        );
        assert_eq!(first, [EventId(2)], "{name}");
        assert_eq!(second, [EventId(4)], "{name}");

        // Rolling back from the speculative result deletes it and everything after it, and leaves
        // a marker naming what it deleted.
        // The rollback also takes the VM's usage back to the checkpoint's.
        let checkpointed = Usage {
            cpu_ms: 400,
            ..Usage::default()
        };
        assert!(workspace.rollback(&checkpointed).await?, "{name}");
        assert_eq!(
            database.workspace_usage(id).await?,
            Some(checkpointed),
            "{name}"
        );
        let log = database.read_log(thread, EventId(0), 100).await?;
        assert_eq!(
            kinds(&log),
            [
                (1, EntryType::Response, None),
                (2, EntryType::Request, None),
                (5, EntryType::Rollback, None),
            ],
            "{name}"
        );
        assert_eq!(log[2].data, json!({ "from": 3 }), "{name}");
        assert_eq!(
            lease
                .commit(speculative, vec![NewEntry::Log(json!("stale"))], false)
                .await?,
            Commit::LeaseLost,
            "{name}: the harness's lease was taken away"
        );
        assert_eq!(
            database
                .append_response(thread, Some(second[0]), &json!("late"))
                .await?,
            Append::NotAnswerable,
            "{name}: a late result for a rolled-back request fails"
        );

        // The first request is queued again, and new events never reuse rolled-back IDs.
        let event = workspace.next_event().await?.unwrap();
        assert_eq!(event.request, first[0], "{name}");
        let replacement = workspace
            .respond(&event, &json!("replacement"), None, None, &Usage::default())
            .await?
            .unwrap();
        assert_eq!(replacement, EventId(6), "{name}");
        assert!(workspace.next_event().await?.is_none(), "{name}");

        // The replacement is new to the harness, which picks up after its last kept entry.
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(lease.consumed_through(), first[0], "{name}");
        assert_eq!(
            kinds(&database.read_log(thread, first[0], 100).await?),
            [
                (5, EntryType::Rollback, None),
                (6, EntryType::Response, Some(2)),
            ],
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_spawn_creates_its_forked_child_and_answers_the_request_in_one_transaction() -> Result<()>
{
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, parent) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, parent, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        let ids = committed(
            lease
                .commit(
                    message,
                    vec![NewEntry::Request {
                        target: Target::Thread,
                        data: json!({ "task": "look around" }),
                    }],
                    false,
                )
                .await?,
        );
        // The child starts with a copy of the parent's message.
        let forked = database.read_log(parent, EventId(0), 1).await?;
        let mut child = new_thread(workspace, Some(parent));
        child.metadata.forked_through = Some(message);
        let prompt = json!({ "user": "Look around" });
        let spawned = database
            .spawn(parent, ids[0], &child, &forked, &prompt, |child| {
                Ok(json!({ "child": child }))
            })
            .await?;
        assert_eq!(spawned, Append::Appended(EventId(3)), "{name}");

        let children = database.children(Some(parent), false).await?;
        assert_eq!(children.len(), 1, "{name}");
        assert_eq!(children[0].workspace_id, workspace, "{name}");
        assert_eq!(children[0].metadata.forked_through, Some(message), "{name}");
        let log = database.read_log(children[0].id, EventId(0), 100).await?;
        assert_eq!(
            kinds(&log),
            [
                (1, EntryType::Response, None),
                (2, EntryType::Response, None),
            ],
            "{name}"
        );
        assert_eq!(
            (&log[0].data, &log[1].data),
            (&json!("hi"), &prompt),
            "{name}"
        );
        let parent_log = database.read_log(parent, ids[0], 100).await?;
        assert_eq!(
            kinds(&parent_log),
            [(3, EntryType::Response, Some(2))],
            "{name}"
        );
        assert_eq!(
            parent_log[0].data,
            json!({ "child": children[0].id }),
            "{name}"
        );

        // An answered spawn creates no second child.
        let again = database
            .spawn(parent, ids[0], &child, &[], &prompt, |child| {
                Ok(json!({ "child": child }))
            })
            .await?;
        assert_eq!(again, Append::NotAnswerable, "{name}");
        assert_eq!(
            database.children(Some(parent), false).await?.len(),
            1,
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_batch_commits_only_against_the_log_it_read() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (_, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let first = append(&database, thread, None, json!("first")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();

        // A message arriving while the harness runs makes its batch stale.
        let second = append(&database, thread, None, json!("second")).await?;
        assert_eq!(
            lease
                .commit(first, vec![NewEntry::Log(json!("answer"))], false)
                .await?,
            Commit::Stale,
            "{name}"
        );
        assert_eq!(
            database.read_log(thread, EventId(0), 100).await?.len(),
            2,
            "{name}"
        );
        assert!(
            lease.renew(LEASE).await?,
            "{name}: a stale batch keeps the lease"
        );

        let ids = committed(
            lease
                .commit(second, vec![NewEntry::Log(json!("answer"))], false)
                .await?,
        );
        assert_eq!(ids, [EventId(3)], "{name}");

        // An empty batch still records that the harness consumed the log.
        let empty = append(&database, thread, None, json!("third")).await?;
        assert_eq!(
            lease.commit(empty, Vec::new(), true).await?,
            Commit::Committed {
                ids: Vec::new(),
                through: EventId(5),
            },
            "{name}"
        );
        let log = database.read_log(thread, empty, 100).await?;
        assert_eq!(kinds(&log), [(5, EntryType::Log, None)], "{name}");
        assert_eq!(log[0].data, Value::Null, "{name}");
        assert!(
            database.claim_thread("harness", LEASE).await?.is_none(),
            "{name}: nothing is new to the harness"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_repeated_idempotency_key_returns_what_the_first_call_created() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let consistency = Consistency::default();
        let Keyed::Created(workspace) = database
            .create_workspace(
                None,
                None,
                &DeviceConfig::default(),
                None,
                consistency,
                Some("repo"),
            )
            .await?
        else {
            panic!("{name}: the first use of a key creates");
        };
        assert_eq!(
            database
                .create_workspace(
                    None,
                    None,
                    &DeviceConfig::default(),
                    None,
                    consistency,
                    Some("repo")
                )
                .await?,
            Keyed::Existing(workspace),
            "{name}"
        );

        let Some(Keyed::Created(thread)) = database
            .create_thread(&new_thread(workspace, None), Some("main"))
            .await?
        else {
            panic!("{name}: the first use of a key creates");
        };
        assert_eq!(
            database
                .create_thread(&new_thread(workspace, None), Some("main"))
                .await?,
            Some(Keyed::Existing(thread)),
            "{name}"
        );
        let Keyed::Created(other) = database
            .create_workspace(
                None,
                None,
                &DeviceConfig::default(),
                None,
                consistency,
                None,
            )
            .await?
        else {
            panic!("{name}: a workspace without a key is created");
        };
        assert!(
            matches!(
                database
                    .create_thread(&new_thread(other, None), Some("main"))
                    .await?,
                Some(Keyed::Created(_))
            ),
            "{name}: thread keys are scoped to their workspace"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_dead_workspace_kills_its_threads_and_takes_no_new_ones() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        database.mark_workspace_dead(workspace).await?;

        assert!(!database.thread(thread).await?.unwrap().alive, "{name}");
        assert_eq!(
            database
                .create_thread(&new_thread(workspace, None), None)
                .await?,
            None,
            "{name}"
        );
        assert_eq!(
            database
                .create_thread(&new_thread(WorkspaceId(999), None), None)
                .await?,
            None,
            "{name}: a missing workspace takes no threads"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_save_commits_with_the_answer_it_holds_and_only_under_the_lease() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, thread, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        committed(
            lease
                .commit(
                    message,
                    vec![request(Target::Workspace, json!({ "tool": "first" }))],
                    true,
                )
                .await?,
        );

        let first = database
            .claim_workspace("first", Duration::from_millis(1), |_| true)
            .await?
            .unwrap();
        assert!(
            first.mark_ready("saves/1", &Usage::default()).await?,
            "{name}"
        );
        let event = first.next_event().await?.unwrap();
        let answered = first
            .respond(
                &event,
                &json!("ran"),
                None,
                Some("saves/2"),
                &Usage::default(),
            )
            .await?
            .unwrap();
        let again = first
            .respond(
                &event,
                &json!("again"),
                None,
                Some("saves/3"),
                &Usage::default(),
            )
            .await;
        assert_eq!(
            again.map_err(|error| error.to_string()),
            Err("Record the workspace response".into()),
            "{name}: one response per request"
        );
        let record = database.workspace(workspace).await?.unwrap();
        assert_eq!(record.state, WorkspaceState::Ready, "{name}");
        assert_eq!(
            record.checkpoint_pointer.as_deref(),
            Some("saves/2"),
            "{name}: a failed response moves no pointer"
        );

        // Once a newer holder claims the workspace, the first can't answer or save.
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        committed(
            lease
                .commit(
                    answered,
                    vec![request(Target::Workspace, json!({ "tool": "second" }))],
                    false,
                )
                .await?,
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        let second = database
            .claim_workspace("second", LEASE, |_| true)
            .await?
            .unwrap();
        let event = second.next_event().await?.unwrap();
        assert_eq!(
            first
                .respond(
                    &event,
                    &json!("stale"),
                    None,
                    Some("stale"),
                    &Usage::default()
                )
                .await?,
            None,
            "{name}"
        );
        assert!(
            !first.mark_ready("stale", &Usage::default()).await?,
            "{name}"
        );
        assert!(
            !first.set_checkpoint("stale", &Usage::default()).await?,
            "{name}"
        );
        assert_eq!(
            database
                .workspace(workspace)
                .await?
                .unwrap()
                .checkpoint_pointer
                .as_deref(),
            Some("saves/2"),
            "{name}"
        );

        // A workspace deleted while it was built stays dead, keeping its first save.
        database.mark_workspace_dead(workspace).await?;
        assert!(
            second.mark_ready("saves/4", &Usage::default()).await?,
            "{name}"
        );
        let record = database.workspace(workspace).await?.unwrap();
        assert_eq!(record.state, WorkspaceState::Dead, "{name}");
        assert_eq!(
            record.checkpoint_pointer.as_deref(),
            Some("saves/4"),
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_dead_workspace_is_claimed_only_to_finish_a_dead_holders_work() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, _) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let lease = database
            .claim_workspace("crashed", Duration::from_millis(1), |_| true)
            .await?
            .unwrap();
        assert!(
            lease
                .mark_ready("workspaces/1/saves/1", &Usage::default())
                .await?,
            "{name}"
        );
        database.mark_workspace_dead(workspace).await?;
        tokio::time::sleep(Duration::from_millis(20)).await;

        // The holder died without cleaning it up, so another one cleans it up.
        let lease = database
            .claim_workspace("other", LEASE, |_| true)
            .await?
            .unwrap();
        assert_eq!(lease.workspace().state, WorkspaceState::Dead, "{name}");
        lease.mark_deleted().await?;
        assert!(
            database
                .claim_workspace("other", LEASE, |_| true)
                .await?
                .is_none(),
            "{name}: a deleted workspace has no more work"
        );
        // Deleting it again leaves it deleted.
        database.mark_workspace_dead(workspace).await?;
        assert_eq!(
            database.workspace(workspace).await?.unwrap().state,
            WorkspaceState::Deleted,
            "{name}"
        );
        assert!(
            database
                .claim_workspace("other", LEASE, |_| true)
                .await?
                .is_none(),
            "{name}"
        );
        assert_eq!(
            database
                .workspace(workspace)
                .await?
                .unwrap()
                .checkpoint_pointer
                .as_deref(),
            Some("workspaces/1/saves/1"),
            "{name}: its latest save is kept"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_released_workspace_deleted_later_is_claimed_once_to_clean_it_up() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, _) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let lease = database
            .claim_workspace("idle", LEASE, |_| true)
            .await?
            .unwrap();
        assert!(
            lease
                .mark_ready("workspaces/1/saves/1", &Usage::default())
                .await?,
            "{name}"
        );
        // It went idle and released its lease, so nothing holds it.
        lease.release().await?;
        assert!(
            database
                .claim_workspace("other", LEASE, |_| true)
                .await?
                .is_none(),
            "{name}: an idle workspace has no work"
        );

        database.mark_workspace_dead(workspace).await?;
        let lease = database
            .claim_workspace("other", LEASE, |_| true)
            .await?
            .unwrap();
        assert_eq!(lease.workspace().state, WorkspaceState::Dead, "{name}");
        lease.mark_deleted().await?;
        assert!(
            database
                .claim_workspace("other", LEASE, |_| true)
                .await?
                .is_none(),
            "{name}: a deleted workspace has no more work"
        );
        assert!(
            !database.take_responder(&[workspace], "late").await?,
            "{name}: a deleted workspace takes no responder"
        );
    }

    Ok(())
}

#[tokio::test]
async fn pending_requests_name_who_makes_their_threads_model_calls() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, _) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let mut harness = new_thread(workspace, None);
        harness.metadata.model_calls = ModelCaller::Harness;
        let Some(Keyed::Created(thread)) = database.create_thread(&harness, None).await? else {
            panic!("a thread on a live workspace is created");
        };
        let message = append(&database, thread, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(lease.thread().id, thread, "{name}");
        lease
            .commit(
                message,
                vec![
                    request(Target::Model, json!({ "call": 1 })),
                    request(Target::Client, json!({ "tool": "open" })),
                ],
                true,
            )
            .await?;

        let pending = database
            .pending_requests(None, &[Target::Model, Target::Client])
            .await?;
        assert_eq!(
            pending
                .iter()
                .map(|request| (request.model_calls, request.harness_calls_model()))
                .collect::<Vec<_>>(),
            [(ModelCaller::Harness, true), (ModelCaller::Harness, false)],
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn the_newest_responder_owns_a_workspace_and_sees_its_unanswered_requests() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, thread, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        let ids = committed(
            lease
                .commit(
                    message,
                    vec![
                        request(Target::Model, json!({ "call": 1 })),
                        request(Target::Workspace, json!({ "tool": "bash" })),
                        request(Target::Client, json!({ "tool": "open" })),
                    ],
                    true,
                )
                .await?,
        );
        let targets = [Target::Model, Target::Client];
        assert!(
            database
                .pending_requests(Some("first"), &targets)
                .await?
                .is_empty(),
            "{name}: nobody owns the workspace yet"
        );

        assert!(
            database.take_responder(&[workspace], "first").await?,
            "{name}"
        );
        assert_eq!(
            database.owned_workspaces("first").await?,
            [workspace],
            "{name}"
        );
        let pending = database.pending_requests(Some("first"), &targets).await?;
        assert_eq!(
            pending
                .iter()
                .map(|request| (request.request, request.target))
                .collect::<Vec<_>>(),
            [(ids[0], Target::Model), (ids[2], Target::Client)],
            "{name}"
        );
        assert_eq!(pending[0].workspace_id, workspace, "{name}");
        assert_eq!(pending[0].thread_id, thread, "{name}");
        assert_eq!(pending[0].data, json!({ "call": 1 }), "{name}");
        assert_eq!(
            database
                .pending_requests(Some("first"), &[Target::Client])
                .await?
                .len(),
            1,
            "{name}"
        );

        append(&database, thread, Some(ids[0]), json!("answer")).await?;
        assert_eq!(
            database
                .pending_requests(Some("first"), &targets)
                .await?
                .len(),
            1,
            "{name}: an answered request is no longer pending"
        );

        assert!(
            database.take_responder(&[workspace], "second").await?,
            "{name}"
        );
        assert!(
            database.owned_workspaces("first").await?.is_empty(),
            "{name}"
        );
        assert!(
            database
                .pending_requests(Some("first"), &targets)
                .await?
                .is_empty(),
            "{name}"
        );
        assert_eq!(
            database
                .pending_requests(Some("second"), &targets)
                .await?
                .len(),
            1,
            "{name}"
        );

        database.mark_thread_dead(thread).await?;
        assert!(
            database
                .pending_requests(Some("second"), &targets)
                .await?
                .is_empty(),
            "{name}: a dead thread's requests are not pending"
        );
        database.mark_workspace_dead(workspace).await?;
        assert!(
            !database.take_responder(&[workspace], "third").await?,
            "{name}"
        );
        assert_eq!(
            database.owned_workspaces("second").await?,
            [workspace],
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_result_the_harness_has_not_seen_survives_a_later_rollback() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (_, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, thread, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        let ids = committed(
            lease
                .commit(
                    message,
                    vec![
                        request(Target::Model, json!({ "call": 1 })),
                        request(Target::Workspace, json!({ "tool": "bash" })),
                    ],
                    true,
                )
                .await?,
        );

        // The model answers, then the workspace answers speculatively and is rolled back before the
        // harness sees either result.
        let model = append(&database, thread, Some(ids[0]), json!("model")).await?;
        let workspace = database
            .claim_workspace("workspace", LEASE, |_| true)
            .await?
            .unwrap();
        let event = workspace.next_event().await?.unwrap();
        let speculative = workspace
            .respond(&event, &json!("first"), None, None, &Usage::default())
            .await?
            .unwrap();
        assert!(workspace.rollback(&Usage::default()).await?, "{name}");

        // The marker isn't a harness entry, so the model result is still new work.
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(lease.consumed_through(), ids[1], "{name}");
        let unseen = database
            .read_log(thread, lease.consumed_through(), 100)
            .await?;
        assert_eq!(
            kinds(&unseen),
            [
                (model.0, EntryType::Response, Some(ids[0].0)),
                (speculative.0 + 1, EntryType::Rollback, None),
            ],
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_rollback_keeps_what_the_checkpoint_holds_and_queues_the_rest_again() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, first) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let Some(Keyed::Created(second)) = database
            .create_thread(&new_thread(workspace, None), None)
            .await?
        else {
            panic!("a thread on a live workspace is created");
        };
        let mut requests = Vec::new();
        for (thread, tool) in [(first, "first"), (second, "second")] {
            let message = append(&database, thread, None, json!("hi")).await?;
            let lease = database.claim_thread("harness", LEASE).await?.unwrap();
            requests.extend(committed(
                lease
                    .commit(
                        message,
                        vec![request(Target::Workspace, json!({ "tool": tool }))],
                        true,
                    )
                    .await?,
            ));
        }

        // The first thread's answer is checkpointed; the second's isn't, nor is the first
        // thread's next one.
        let lease = database
            .claim_workspace("workspace", LEASE, |_| true)
            .await?
            .unwrap();
        let event = lease.next_event().await?.unwrap();
        let durable = lease
            .respond(
                &event,
                &json!("durable"),
                None,
                Some("saves/1"),
                &Usage::default(),
            )
            .await?
            .unwrap();
        let event = lease.next_event().await?.unwrap();
        let speculative = lease
            .respond(&event, &json!("speculative"), None, None, &Usage::default())
            .await?
            .unwrap();
        let harness = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(harness.thread().id, first, "{name}");
        let third = committed(
            harness
                .commit(
                    durable,
                    vec![request(Target::Workspace, json!({ "tool": "third" }))],
                    false,
                )
                .await?,
        );
        let event = lease.next_event().await?.unwrap();
        let later = lease
            .respond(&event, &json!("later"), None, None, &Usage::default())
            .await?
            .unwrap();

        // Each thread loses its answers past the checkpoint, and their requests run again in
        // their original order.
        assert!(lease.rollback(&Usage::default()).await?, "{name}");
        assert_eq!(
            kinds(&database.read_log(first, EventId(0), 100).await?),
            [
                (1, EntryType::Response, None),
                (2, EntryType::Request, None),
                (durable.0, EntryType::Response, Some(2)),
                (third[0].0, EntryType::Request, None),
                (later.0 + 1, EntryType::Rollback, None),
            ],
            "{name}"
        );
        assert_eq!(
            kinds(&database.read_log(second, EventId(0), 100).await?),
            [
                (1, EntryType::Response, None),
                (2, EntryType::Request, None),
                (speculative.0 + 1, EntryType::Rollback, None),
            ],
            "{name}"
        );
        let event = lease.next_event().await?.unwrap();
        assert_eq!(
            (event.thread_id, event.request),
            (second, requests[1]),
            "{name}"
        );
        lease
            .respond(&event, &json!("again"), None, None, &Usage::default())
            .await?
            .unwrap();
        let event = lease.next_event().await?.unwrap();
        assert_eq!(
            (event.thread_id, event.request),
            (first, third[0]),
            "{name}"
        );
        lease
            .respond(&event, &json!("again"), None, None, &Usage::default())
            .await?
            .unwrap();

        // A checkpoint taken without an answer holds every answered request.
        assert!(
            lease.set_checkpoint("saves/2", &Usage::default()).await?,
            "{name}"
        );
        let before = database.read_log(first, EventId(0), 100).await?;
        assert!(lease.rollback(&Usage::default()).await?, "{name}");
        assert_eq!(
            database.read_log(first, EventId(0), 100).await?,
            before,
            "{name}: nothing is past the checkpoint"
        );
    }

    Ok(())
}

#[tokio::test]
async fn answers_given_offline_after_a_save_survive_a_rollback_to_be_replayed() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (_, thread) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, thread, None, json!("hi")).await?;
        let harness = database.claim_thread("harness", LEASE).await?.unwrap();
        let tools = ["saved", "offline", "speculative"];
        committed(
            harness
                .commit(
                    message,
                    tools
                        .iter()
                        .map(|tool| request(Target::Workspace, json!({ "tool": tool })))
                        .collect(),
                    true,
                )
                .await?,
        );

        // The save holds the first answer; the second moves the checkpoint without a new save.
        let lease = database
            .claim_workspace("workspace", LEASE, |_| true)
            .await?
            .unwrap();
        for (tool, checkpoint) in tools.iter().zip([Some("saves/1"), Some("saves/1"), None]) {
            let event = lease.next_event().await?.unwrap();
            lease
                .respond(&event, &json!(tool), None, checkpoint, &Usage::default())
                .await?
                .unwrap();
        }
        assert!(lease.rollback(&Usage::default()).await?, "{name}");

        let answered = |after| {
            let lease = &lease;
            async move {
                Ok::<_, anyhow::Error>(
                    lease
                        .answered_after(SequenceIndex(after))
                        .await?
                        .into_iter()
                        .map(|(event, response)| (event.data["tool"].clone(), response))
                        .collect::<Vec<_>>(),
                )
            }
        };
        assert_eq!(
            answered(1).await?,
            [(json!("offline"), json!("offline"))],
            "{name}: the offline answer is kept, the speculative one rolled back"
        );
        assert_eq!(answered(0).await?.len(), 2, "{name}");
        assert_eq!(
            lease.next_event().await?.unwrap().data["tool"],
            json!("speculative"),
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_subagent_request_always_waits_for_a_checkpoint() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let Keyed::Created(workspace) = database
            .create_workspace(
                None,
                None,
                &DeviceConfig::default(),
                None,
                Consistency::default(),
                None,
            )
            .await?
        else {
            panic!("a workspace without a key is always created");
        };
        let Some(Keyed::Created(thread)) = database
            .create_thread(&new_thread(workspace, None), None)
            .await?
        else {
            panic!("a thread on a live workspace is created");
        };
        let message = append(&database, thread, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        committed(
            lease
                .commit(
                    message,
                    vec![request(Target::Workspace, json!({ "tool": "first" }))],
                    true,
                )
                .await?,
        );

        // With no consistency asked for, a speculative result holds back only subagent requests.
        let workspace = database
            .claim_workspace("workspace", LEASE, |_| true)
            .await?
            .unwrap();
        let event = workspace.next_event().await?.unwrap();
        let speculative = workspace
            .respond(&event, &json!("first"), None, None, &Usage::default())
            .await?
            .unwrap();
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert!(
            lease.waits_for_checkpoint(Target::Thread, None).await?,
            "{name}"
        );
        assert!(
            !lease.waits_for_checkpoint(Target::Model, None).await?,
            "{name}"
        );
        let asked = committed(
            lease
                .commit(
                    speculative,
                    vec![
                        request(Target::Workspace, json!({ "tool": "checkpoint" })),
                        request(Target::Thread, json!({ "agent": "list" })),
                        request(Target::Model, json!({ "call": 1 })),
                    ],
                    false,
                )
                .await?,
        );
        let pending = |target| {
            let database = database.clone();
            async move {
                Ok::<_, anyhow::Error>(
                    database
                        .pending_requests(None, &[target])
                        .await?
                        .into_iter()
                        .map(|pending| pending.request)
                        .collect::<Vec<_>>(),
                )
            }
        };
        assert!(pending(Target::Thread).await?.is_empty(), "{name}");
        assert_eq!(pending(Target::Model).await?, [asked[2]], "{name}");
        // A request waits only for results before it.
        assert!(
            lease
                .waits_for_checkpoint(Target::Thread, Some(asked[1]))
                .await?,
            "{name}"
        );
        assert!(
            !lease
                .waits_for_checkpoint(Target::Thread, Some(speculative))
                .await?,
            "{name}"
        );

        // The checkpoint releases it.
        let event = workspace.next_event().await?.unwrap();
        assert_eq!(event.request, asked[0], "{name}");
        workspace
            .respond(
                &event,
                &json!("checkpoint"),
                None,
                Some("saves/1"),
                &Usage::default(),
            )
            .await?
            .unwrap();
        assert_eq!(pending(Target::Thread).await?, [asked[1]], "{name}");
        assert!(
            !lease.waits_for_checkpoint(Target::Thread, None).await?,
            "{name}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_request_after_a_speculative_result_waits_until_a_checkpoint_holds_it() -> Result<()> {
    for TestDatabase {
        database,
        name,
        _kept,
    } in databases().await?
    {
        let (workspace, first) = workspace_thread(&database, ARCHIVE, MODEL_WAITS).await?;
        let message = append(&database, first, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        let before = committed(
            lease
                .commit(
                    message,
                    vec![
                        request(Target::Model, json!({ "call": 1 })),
                        request(Target::Workspace, json!({ "tool": "bash" })),
                    ],
                    true,
                )
                .await?,
        );
        let Some(Keyed::Created(second)) = database
            .create_thread(&new_thread(workspace, None), None)
            .await?
        else {
            panic!("a thread on a live workspace is created");
        };
        let message = append(&database, second, None, json!("hi")).await?;
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(lease.thread().id, second, "{name}");
        let other = committed(
            lease
                .commit(
                    message,
                    vec![request(Target::Model, json!({ "call": 2 }))],
                    true,
                )
                .await?,
        );

        let workspace = database
            .claim_workspace("workspace", LEASE, |_| true)
            .await?
            .unwrap();
        let event = workspace.next_event().await?.unwrap();
        let speculative = workspace
            .respond(&event, &json!("bash"), None, None, &Usage::default())
            .await?
            .unwrap();
        let lease = database.claim_thread("harness", LEASE).await?.unwrap();
        assert_eq!(lease.thread().id, first, "{name}");
        let after = committed(
            lease
                .commit(
                    speculative,
                    vec![
                        request(Target::Model, json!({ "call": 3 })),
                        request(Target::Client, json!({ "tool": "open" })),
                        request(Target::Workspace, json!({ "tool": "checkpoint" })),
                    ],
                    true,
                )
                .await?,
        );
        let pending = || async {
            Ok::<_, anyhow::Error>(
                database
                    .pending_requests(None, &[Target::Model, Target::Client])
                    .await?
                    .into_iter()
                    .map(|pending| (pending.thread_id, pending.request))
                    .collect::<Vec<_>>(),
            )
        };

        // Under model consistency only the model request after the speculative result waits;
        // the one before it, the client request, and the other thread's are pending.
        assert_eq!(
            pending().await?,
            [(first, before[0]), (first, after[1]), (second, other[0]),],
            "{name}"
        );

        let event = workspace.next_event().await?.unwrap();
        assert_eq!(event.request, after[2], "{name}");
        workspace
            .respond(
                &event,
                &json!("checkpoint"),
                None,
                Some("saves/1"),
                &Usage::default(),
            )
            .await?
            .unwrap();
        assert_eq!(
            pending().await?,
            [
                (first, before[0]),
                (first, after[0]),
                (first, after[1]),
                (second, other[0]),
            ],
            "{name}: the checkpoint holds the result"
        );
    }

    Ok(())
}
