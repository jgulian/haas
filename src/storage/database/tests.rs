use std::{
    num::{NonZeroU16, NonZeroU32},
    time::{Duration, UNIX_EPOCH},
};

use serde_json::json;
use sqlx::{query_as, query_scalar, types::Json};

use super::{
    Database,
    leases::{InstanceConfig, InstanceKind, ModelRequestHandler, SessionMetadata},
    send_message_requests::{SendMessageRequest, UserMessage},
    streams::StreamSide,
};
use crate::{
    coordinator::{
        leasing::{EndReason, LeaseTarget, WorkspaceId},
        registry::WorkerKind,
    },
    testing::TestDatabase,
};

const TEST_WORKSPACE: InstanceConfig = InstanceConfig::Workspace {
    memory_gbs: NonZeroU16::new(4).unwrap(),
    cpus: NonZeroU16::new(4).unwrap(),
    disk_gbs: NonZeroU32::MIN,
};

const TEST_WORKSPACE_WORKER: WorkerKind = WorkerKind::Workspace {
    memory_gbs: 4,
    cpus: 4,
};

#[tokio::test]
async fn registering_a_worker_inserts_its_row() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;

    // Execution
    let worker = database
        .register_worker(TEST_WORKSPACE_WORKER, "workspace:1")
        .await;

    // Checks
    let stored: (String, String, i64, i64) =
        query_as("SELECT kind::TEXT, address, memory_gbs, cpus FROM workers WHERE id = $1")
            .bind(worker)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(stored, ("workspace".into(), "workspace:1".into(), 4, 4));
}

#[tokio::test]
async fn adding_a_workspace_inserts_it_into_a_new_session() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session = database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;

    // Execution
    let instance = database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();

    // Checks
    let (stored_session, kind, Json(config)): (i64, InstanceKind, Json<InstanceConfig>) =
        query_as("SELECT session, kind, config FROM instances WHERE id = $1")
            .bind(instance)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(
        (stored_session, kind, config),
        (session, InstanceKind::Workspace, TEST_WORKSPACE)
    );
}

#[tokio::test]
async fn taking_a_lease_hands_out_the_free_instance() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let worker = database
        .register_worker(TEST_WORKSPACE_WORKER, "workspace:1")
        .await;
    let session = database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;
    let instance = database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();

    // Execution
    let taken = database.take_lease(worker).await.unwrap();

    // Checks
    let target = LeaseTarget::Workspace(WorkspaceId(instance as u64));
    assert_eq!(
        (taken.session, taken.target, taken.fence),
        (session, target, 1)
    );
}

#[tokio::test]
async fn renewing_a_held_lease_succeeds() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let worker = database
        .register_worker(TEST_WORKSPACE_WORKER, "workspace:1")
        .await;
    let session = database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;
    let instance = database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();
    let taken = database.take_lease(worker).await.unwrap();

    // Execution
    let renewed = database.renew_lease(instance, taken.fence).await;

    // Checks
    assert!(renewed);
}

#[tokio::test]
async fn ending_a_frozen_lease_frees_its_instance() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let worker = database
        .register_worker(TEST_WORKSPACE_WORKER, "workspace:1")
        .await;
    let session = database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;
    let instance = database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();
    let taken = database.take_lease(worker).await.unwrap();

    // Execution
    database
        .end_lease(instance, taken.fence, &EndReason::Frozen)
        .await;

    // Checks
    let instance_worker: Option<i64> = query_scalar("SELECT worker FROM instances WHERE id = $1")
        .bind(instance)
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(instance_worker, None);
}

#[tokio::test]
async fn opening_a_stream_takes_its_first_side() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session = database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;
    let instance = database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();

    // Execution
    let side = database.open_stream(instance, "terminal").await;

    // Checks
    let stored: (i64, String, StreamSide, i64) =
        query_as("SELECT session, name, side, instance FROM stream_ends")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(side, Ok(StreamSide::First));
    assert_eq!(
        stored,
        (session, "terminal".into(), StreamSide::First, instance)
    );
}

#[tokio::test]
async fn an_instances_lease_state_has_its_sessions_taking_checkpoint() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session = database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;
    let instance = database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();
    let checkpoint: i64 = query_scalar("SELECT id FROM checkpoints WHERE session = $1")
        .bind(session)
        .fetch_one(&database.pool)
        .await
        .unwrap();

    // Execution
    let lease_state = database.lease_state(instance).await;

    // Checks
    assert_eq!(
        (
            lease_state.fence,
            lease_state.taking_checkpoint,
            lease_state.frozen
        ),
        (0, Some(checkpoint), false)
    );
}

#[tokio::test]
async fn the_recovery_line_is_the_sessions_committed_checkpoint() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session: i64 = query_scalar(
        r#"INSERT INTO sessions (metadata) VALUES ('{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#,
    )
    .fetch_one(&database.pool)
    .await
    .unwrap();
    let checkpoint: i64 = query_scalar(
        "INSERT INTO checkpoints (session, file_store_base_location, status, resume_at)
         VALUES ($1, 'checkpoints/1', 'committed', to_timestamp(60))
         RETURNING id",
    )
    .bind(session)
    .fetch_one(&database.pool)
    .await
    .unwrap();

    // Execution
    let recovery_line = database.recovery_line(session).await.unwrap();

    // Checks
    assert_eq!(
        (recovery_line.checkpoint, recovery_line.resume_at),
        (checkpoint, UNIX_EPOCH + Duration::from_secs(60))
    );
}

#[tokio::test]
async fn requesting_a_frozen_checkpoint_inserts_it_and_freezes_the_session() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session: i64 = query_scalar(
        r#"INSERT INTO sessions (metadata) VALUES ('{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#,
    )
    .fetch_one(&database.pool)
    .await
    .unwrap();

    // Execution
    database
        .request_checkpoint(session, true, "checkpoints/1")
        .await;

    // Checks
    let stored: (String, String, bool) = query_as(
        "SELECT checkpoints.file_store_base_location, checkpoints.status::TEXT, sessions.frozen
         FROM checkpoints
         JOIN sessions ON sessions.id = checkpoints.session",
    )
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(stored, ("checkpoints/1".into(), "taking".into(), true));
}

#[tokio::test]
async fn registering_the_only_instance_commits_the_checkpoint() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let worker = database
        .register_worker(TEST_WORKSPACE_WORKER, "workspace:1")
        .await;
    let session = database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;
    let instance = database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();
    let taken = database.take_lease(worker).await.unwrap();
    let checkpoint: i64 = query_scalar("SELECT id FROM checkpoints WHERE session = $1")
        .bind(session)
        .fetch_one(&database.pool)
        .await
        .unwrap();

    // Execution
    let registered = database
        .register_checkpoint(instance, taken.fence, checkpoint)
        .await;

    // Checks
    let status: String = query_scalar("SELECT status::TEXT FROM checkpoints WHERE id = $1")
        .bind(checkpoint)
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(registered, Ok(()));
    assert_eq!(status, "committed");
}

#[tokio::test]
async fn a_sessions_first_checkpoint_waits_for_every_instance_to_register() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let workspace_worker = database
        .register_worker(TEST_WORKSPACE_WORKER, "workspace:1")
        .await;
    let harness_worker = database
        .register_worker(WorkerKind::Harness { slots: 1 }, "harness:1")
        .await;
    let session = database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;
    let workspace = database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();
    let agent = database
        .add_instance(session, &InstanceConfig::Agent)
        .await
        .unwrap();
    let workspace_lease = database.take_lease(workspace_worker).await.unwrap();
    let agent_lease = database.take_lease(harness_worker).await.unwrap();
    let checkpoint: i64 = query_scalar("SELECT id FROM checkpoints WHERE session = $1")
        .bind(session)
        .fetch_one(&database.pool)
        .await
        .unwrap();
    let mut session_changes = database.listen_for_session_changes(session).await;

    // Execution
    database
        .register_checkpoint(workspace, workspace_lease.fence, checkpoint)
        .await
        .unwrap();
    let status_before_the_agent_registers: String =
        query_scalar("SELECT status::TEXT FROM checkpoints WHERE id = $1")
            .bind(checkpoint)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    let (outcome, registered) = tokio::join!(
        session_changes.checkpoint_outcome(checkpoint),
        database.register_checkpoint(agent, agent_lease.fence, checkpoint),
    );

    // Checks
    let recovery_line = database.recovery_line(session).await.unwrap();
    assert_eq!(status_before_the_agent_registers, "taking");
    assert_eq!(registered, Ok(()));
    assert_eq!(outcome, Ok(Some(recovery_line.resume_at)));
}

#[tokio::test]
async fn restoring_a_frozen_session_unfreezes_it() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session: i64 = query_scalar(r#"INSERT INTO sessions (frozen, metadata) VALUES (TRUE, '{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#)
        .fetch_one(&database.pool)
        .await
        .unwrap();

    // Execution
    database.restore(session).await;

    // Checks
    let frozen: bool = query_scalar("SELECT frozen FROM sessions WHERE id = $1")
        .bind(session)
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert!(!frozen);
}

#[tokio::test]
async fn a_listener_gives_each_request_after_its_own_in_order() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session: i64 = query_scalar(
        r#"INSERT INTO sessions (metadata) VALUES ('{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#,
    )
    .fetch_one(&database.pool)
    .await
    .unwrap();
    let before = database
        .add_send_message_request(session, &UserMessage::Interrupt)
        .await
        .unwrap();
    let mut listener = database
        .listen_for_send_message_requests(session, before)
        .await;
    let steer = UserMessage::Steer {
        text: "hello".into(),
        interrupt: true,
    };

    // Execution
    let (heard, (second, third)) = tokio::join!(
        async { (listener.next().await, listener.next().await) },
        async {
            let second = database.add_send_message_request(session, &steer).await;
            let third = database
                .add_send_message_request(session, &UserMessage::Interrupt)
                .await;

            (second.unwrap(), third.unwrap())
        },
    );

    // Checks
    assert_eq!(
        heard,
        (
            SendMessageRequest {
                id: second,
                message: steer,
            },
            SendMessageRequest {
                id: third,
                message: UserMessage::Interrupt,
            },
        )
    );
}

#[tokio::test]
async fn an_agents_history_reads_back_as_it_was_last_set() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session: i64 = query_scalar(
        r#"INSERT INTO sessions (metadata) VALUES ('{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#,
    )
    .fetch_one(&database.pool)
    .await
    .unwrap();
    database
        .add_instance(session, &TEST_WORKSPACE)
        .await
        .unwrap();
    let agent = database
        .add_instance(session, &InstanceConfig::Agent)
        .await
        .unwrap();
    database
        .set_agent_history(agent, &[json!({"turn": 1})])
        .await;

    // Execution
    database
        .set_agent_history(agent, &[json!({"turn": 1}), json!({"turn": 2})])
        .await;

    // Checks
    assert_eq!(
        database.session_history(session).await,
        [json!({"turn": 1}), json!({"turn": 2})]
    );
}
