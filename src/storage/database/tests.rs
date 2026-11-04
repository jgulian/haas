use std::time::{Duration, UNIX_EPOCH};

use sqlx::{query_as, query_scalar};

use super::{Database, leases::InstanceKind, streams::StreamSide};
use crate::{
    coordinator::{
        leasing::{EndReason, LeaseTarget, WorkspaceId},
        registry::WorkerKind,
    },
    testing::TestDatabase,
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

    // Execution
    let added = database
        .add_instance(None, InstanceKind::Workspace, 4, 2)
        .await
        .unwrap();

    // Checks
    let stored: (i64, InstanceKind, i64, i64) =
        query_as("SELECT session, kind, memory_gbs, cpus FROM instances WHERE id = $1")
            .bind(added.instance)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(stored, (added.session, InstanceKind::Workspace, 4, 2));
}

#[tokio::test]
async fn taking_a_lease_hands_out_the_free_instance() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let worker = database
        .register_worker(TEST_WORKSPACE_WORKER, "workspace:1")
        .await;
    let added = database
        .add_instance(None, InstanceKind::Workspace, 4, 4)
        .await
        .unwrap();

    // Execution
    let taken = database.take_lease(worker).await.unwrap();

    // Checks
    let target = LeaseTarget::Workspace(WorkspaceId(added.instance as u64));
    assert_eq!(
        (taken.session, taken.target, taken.fence),
        (added.session, target, 1)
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
    let added = database
        .add_instance(None, InstanceKind::Workspace, 4, 4)
        .await
        .unwrap();
    let taken = database.take_lease(worker).await.unwrap();

    // Execution
    let renewed = database.renew_lease(added.instance, taken.fence).await;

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
    let added = database
        .add_instance(None, InstanceKind::Workspace, 4, 4)
        .await
        .unwrap();
    let taken = database.take_lease(worker).await.unwrap();

    // Execution
    database
        .end_lease(added.instance, taken.fence, &EndReason::Frozen)
        .await;

    // Checks
    let instance_worker: Option<i64> = query_scalar("SELECT worker FROM instances WHERE id = $1")
        .bind(added.instance)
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
    let added = database
        .add_instance(None, InstanceKind::Workspace, 4, 4)
        .await
        .unwrap();

    // Execution
    let side = database.open_stream(added.instance, "terminal").await;

    // Checks
    let stored: (i64, String, StreamSide, i64) =
        query_as("SELECT session, name, side, instance FROM stream_ends")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(side, Ok(StreamSide::First));
    assert_eq!(
        stored,
        (
            added.session,
            "terminal".into(),
            StreamSide::First,
            added.instance
        )
    );
}

#[tokio::test]
async fn an_instances_lease_state_has_its_sessions_taking_checkpoint() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let added = database
        .add_instance(None, InstanceKind::Workspace, 4, 4)
        .await
        .unwrap();
    let checkpoint: i64 = query_scalar(
        "INSERT INTO checkpoints (session, file_store_base_location)
         VALUES ($1, 'checkpoints/1')
         RETURNING id",
    )
    .bind(added.session)
    .fetch_one(&database.pool)
    .await
    .unwrap();

    // Execution
    let lease_state = database.lease_state(added.instance).await;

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
    let session: i64 = query_scalar("INSERT INTO sessions DEFAULT VALUES RETURNING id")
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
    let session: i64 = query_scalar("INSERT INTO sessions DEFAULT VALUES RETURNING id")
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
    let added = database
        .add_instance(None, InstanceKind::Workspace, 4, 4)
        .await
        .unwrap();
    let taken = database.take_lease(worker).await.unwrap();
    let checkpoint: i64 = query_scalar(
        "INSERT INTO checkpoints (session, file_store_base_location)
         VALUES ($1, 'checkpoints/1')
         RETURNING id",
    )
    .bind(added.session)
    .fetch_one(&database.pool)
    .await
    .unwrap();

    // Execution
    let registered = database
        .register_checkpoint(added.instance, taken.fence, checkpoint)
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
async fn restoring_a_frozen_session_unfreezes_it() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session: i64 = query_scalar("INSERT INTO sessions (frozen) VALUES (TRUE) RETURNING id")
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
