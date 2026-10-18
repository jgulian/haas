//! A harness worker's lease on one thread, and the writes it fences.

use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use serde_json::Value;
use sqlx::{AssertSqlSafe, Postgres, Row, Transaction};
use tracing::instrument;

use super::{
    Database, EventId, Issuer, NewEntry, SequenceIndex, Target, ThreadId, ThreadRecord,
    WorkspaceId, checkpoint_waits, millis, records::EntryType,
};

/// The right to run one thread's harness. Every write checks that the lease is still held: a
/// claim by another worker or a rollback takes it away.
pub struct ThreadLease {
    database: Database,
    thread: ThreadRecord,
    token: i64,
    consumed_through: EventId,
}

/// What happened to a harness batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Commit {
    /// The batch is in the log. `through` is its last event, which is also everything the
    /// harness has now consumed.
    Committed { ids: Vec<EventId>, through: EventId },
    /// Nothing was written: something was appended to the log after the harness read it.
    /// Reopen the harness from the log and advance again.
    Stale,
    /// Nothing was written: another worker or a rollback took the lease.
    LeaseLost,
}

impl ThreadLease {
    pub(super) fn new(
        database: Database,
        thread: ThreadRecord,
        token: i64,
        consumed_through: EventId,
    ) -> Self {
        Self {
            database,
            thread,
            token,
            consumed_through,
        }
    }

    /// The thread as it was when claimed.
    pub fn thread(&self) -> &ThreadRecord {
        &self.thread
    }

    /// The harness's last entry when the thread was claimed. Every response after it is new to
    /// the harness, because a batch commits only against the log it read.
    pub fn consumed_through(&self) -> EventId {
        self.consumed_through
    }

    /// Extends the lease. Returns `false` when it's no longer held.
    #[instrument(level = "debug", skip_all)]
    pub async fn renew(&self, duration: Duration) -> Result<bool> {
        let renewed = sqlx::query(
            "UPDATE threads SET lease_expiration = $1 \
             WHERE id = $2 AND lease_token = $3 AND lease_owner IS NOT NULL RETURNING id",
        )
        .bind(Utc::now().timestamp_millis() + millis(duration))
        .bind(self.thread.id.0)
        .bind(self.token)
        .fetch_optional(&self.database.pool)
        .await?;

        Ok(renewed.is_some())
    }

    /// Whether a request with `target` waits for a checkpoint: a result in the thread before
    /// `before`, or any result when `before` is `None` (a request committed now), is one the
    /// workspace's consistency, or for a subagent request always, makes it wait for. A committed
    /// request with no answer that doesn't wait is pending.
    pub async fn waits_for_checkpoint(
        &self,
        target: Target,
        before: Option<EventId>,
    ) -> Result<bool> {
        let waits = sqlx::query(AssertSqlSafe(format!(
            "{} AND ur.event_id < $3 LIMIT 1",
            checkpoint_waits("$1", "$2", &format!("'{}'", target.as_sql()))
        )))
        .bind(self.thread.workspace_id.0)
        .bind(self.thread.id.0)
        .bind(before.map_or(i64::MAX, |before| before.0))
        .fetch_optional(&self.database.pool)
        .await?;

        Ok(waits.is_some())
    }

    /// Commits one harness batch in a single transaction, only if the log is unchanged since
    /// the worker read it through `read_through`: the entries in order, and a workspace event
    /// for every workspace request. An empty batch still
    /// writes one `log` row with `null` data, recording that the harness consumed the log.
    /// With `release`, the lease ends in the same transaction.
    #[instrument(skip_all, ret)]
    pub async fn commit(
        &self,
        read_through: EventId,
        mut entries: Vec<NewEntry>,
        release: bool,
    ) -> Result<Commit> {
        let committed = entries.len();
        if entries.is_empty() {
            entries.push(NewEntry::Log(Value::Null));
        }
        let count = entries.len() as i64;
        let mut transaction = self.database.pool.begin().await?;
        let Some(allocated) = sqlx::query(
            "UPDATE threads SET next_event_id = next_event_id + $1 \
             WHERE id = $2 AND lease_token = $3 AND lease_owner IS NOT NULL \
               AND next_event_id = $4 \
             RETURNING next_event_id",
        )
        .bind(count)
        .bind(self.thread.id.0)
        .bind(self.token)
        .bind(read_through.0 + 1)
        .fetch_optional(&mut *transaction)
        .await?
        else {
            return self.rejection(&mut transaction).await;
        };
        let first = allocated.try_get::<i64, _>("next_event_id")? - count;
        let workspace_requests = entries
            .iter()
            .filter(|entry| {
                matches!(
                    entry,
                    NewEntry::Request {
                        target: Target::Workspace,
                        ..
                    }
                )
            })
            .count() as i64;
        let mut next_sequence = if workspace_requests == 0 {
            None
        } else {
            Some(
                reserve_sequence(
                    &mut transaction,
                    self.thread.workspace_id,
                    workspace_requests,
                )
                .await?,
            )
        };

        let mut ids = Vec::with_capacity(entries.len());
        for (offset, entry) in entries.into_iter().enumerate() {
            let event_id = first + offset as i64;
            match entry {
                NewEntry::Log(data) => {
                    insert_row(
                        &mut transaction,
                        self.thread.id,
                        event_id,
                        EntryType::Log,
                        None,
                        &data,
                        Issuer::Harness,
                    )
                    .await?;
                }
                NewEntry::Request { target, data } => {
                    insert_row(
                        &mut transaction,
                        self.thread.id,
                        event_id,
                        EntryType::Request,
                        Some(target),
                        &data,
                        Issuer::Harness,
                    )
                    .await?;
                    if target == Target::Workspace {
                        let sequence = next_sequence
                            .expect("Places were reserved for every workspace request");
                        queue_workspace_request(
                            &mut transaction,
                            self.thread.workspace_id,
                            sequence,
                            self.thread.id,
                            event_id,
                        )
                        .await?;
                        next_sequence = Some(sequence.next());
                    }
                }
            }
            ids.push(EventId(event_id));
        }

        if release {
            sqlx::query(
                "UPDATE threads SET lease_owner = NULL, lease_expiration = NULL WHERE id = $1",
            )
            .bind(self.thread.id.0)
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;
        ids.truncate(committed);

        Ok(Commit::Committed {
            ids,
            through: EventId(first + count - 1),
        })
    }

    /// Ends the lease without writing anything else. Does nothing if it's no longer held.
    pub async fn release(&self) -> Result<()> {
        sqlx::query(
            "UPDATE threads SET lease_owner = NULL, lease_expiration = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(self.thread.id.0)
        .bind(self.token)
        .execute(&self.database.pool)
        .await?;

        Ok(())
    }

    /// Why a commit's guarded update matched nothing: the lease is gone, or the log moved on.
    async fn rejection(&self, transaction: &mut Transaction<'_, Postgres>) -> Result<Commit> {
        let held = sqlx::query(
            "SELECT id FROM threads \
             WHERE id = $1 AND lease_token = $2 AND lease_owner IS NOT NULL",
        )
        .bind(self.thread.id.0)
        .bind(self.token)
        .fetch_optional(&mut **transaction)
        .await?;

        Ok(match held {
            Some(_) => Commit::Stale,
            None => Commit::LeaseLost,
        })
    }
}

/// Reserves `count` consecutive places in `workspace`'s queue, returning the first.
pub(super) async fn reserve_sequence(
    transaction: &mut Transaction<'_, Postgres>,
    workspace: WorkspaceId,
    count: i64,
) -> Result<SequenceIndex> {
    let reserved = sqlx::query(
        "UPDATE workspaces SET next_sequence_index = next_sequence_index + $1 \
         WHERE id = $2 RETURNING next_sequence_index",
    )
    .bind(count)
    .bind(workspace.0)
    .fetch_one(&mut **transaction)
    .await?;

    Ok(SequenceIndex::from_sql(
        reserved.try_get::<i64, _>("next_sequence_index")? - count,
    ))
}

/// Inserts one row into `thread`'s log.
pub(super) async fn insert_row(
    transaction: &mut Transaction<'_, Postgres>,
    thread: ThreadId,
    event_id: i64,
    entry_type: EntryType,
    target: Option<Target>,
    data: &Value,
    issuer: Issuer,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO thread_log (thread_id, event_id, type, target, event_data, issuer) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(thread.0)
    .bind(event_id)
    .bind(entry_type.as_sql())
    .bind(target.map(Target::as_sql))
    .bind(data.to_string())
    .bind(issuer.as_sql())
    .execute(&mut **transaction)
    .await?;

    Ok(())
}

/// Queues the workspace request at `event_id` in `thread`'s log as `sequence` in its
/// workspace's queue.
pub(super) async fn queue_workspace_request(
    transaction: &mut Transaction<'_, Postgres>,
    workspace: WorkspaceId,
    sequence: SequenceIndex,
    thread: ThreadId,
    event_id: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO workspace_events \
         (workspace_id, sequence_index, thread_id, request_event_id) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(workspace.0)
    .bind(sequence.to_sql())
    .bind(thread.0)
    .bind(event_id)
    .execute(&mut **transaction)
    .await?;

    Ok(())
}
