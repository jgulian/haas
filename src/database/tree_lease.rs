//! A harness worker's lease on one tree of threads, and the writes it fences.

use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use serde_json::Value;
use sqlx::{AssertSqlSafe, Row};
use tracing::instrument;

use super::{
    Database, EventId, NewEntry, NewThread, Target, ThreadId, ThreadRecord, checkpoint_waits,
    millis, records::EntryType,
};

/// The right to run one tree's harness: a root thread and every thread under it. The lease is
/// the root's, and every write checks that it is still held: a claim by another worker or a
/// rollback of any of the tree's threads takes it away.
pub struct TreeLease {
    database: Database,
    /// The tree's alive threads as they were when claimed, parents before their children, the
    /// root first, each with the harness's last entry in it then.
    threads: Vec<(ThreadRecord, EventId)>,
    token: i64,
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

impl TreeLease {
    pub(super) fn new(
        database: Database,
        threads: Vec<(ThreadRecord, EventId)>,
        token: i64,
    ) -> Self {
        Self {
            database,
            threads,
            token,
        }
    }

    /// The tree's root as it was when claimed.
    pub fn root(&self) -> &ThreadRecord {
        &self.threads[0].0
    }

    /// The tree's alive threads as they were when claimed, parents before their children.
    pub fn threads(&self) -> impl Iterator<Item = &ThreadRecord> {
        self.threads.iter().map(|(thread, _)| thread)
    }

    /// The harness's last entry in `thread` when the tree was claimed. Every response after it
    /// is new to the harness, because a batch commits only against the log it read.
    ///
    /// # Panics
    /// `thread` isn't one of the tree's threads when it was claimed.
    pub fn consumed_through(&self, thread: ThreadId) -> EventId {
        self.threads
            .iter()
            .find(|(record, _)| record.id == thread)
            .map(|(_, consumed)| *consumed)
            .expect("the thread was in the tree when it was claimed")
    }

    /// Extends the lease. Returns `false` when it's no longer held.
    #[instrument(level = "debug", skip_all)]
    pub async fn renew(&self, duration: Duration) -> Result<bool> {
        let renewed = sqlx::query(
            "UPDATE threads SET lease_expiration = $1 \
             WHERE id = $2 AND lease_token = $3 AND lease_owner IS NOT NULL RETURNING id",
        )
        .bind(Utc::now().timestamp_millis() + millis(duration))
        .bind(self.root().id.0)
        .bind(self.token)
        .fetch_optional(&self.database.pool)
        .await?;

        Ok(renewed.is_some())
    }

    /// Whether a request in `thread` with `target` waits for a checkpoint: a result in the
    /// thread before `before`, or any result when `before` is `None` (a request committed now),
    /// is one the workspace's consistency makes it wait for. A committed request with no answer
    /// that doesn't wait is pending.
    pub async fn waits_for_checkpoint(
        &self,
        thread: ThreadId,
        target: Target,
        before: Option<EventId>,
    ) -> Result<bool> {
        let waits = sqlx::query(AssertSqlSafe(format!(
            "{} AND ur.event_id < $3 LIMIT 1",
            checkpoint_waits("$1", "$2", &format!("'{}'", target.as_sql()))
        )))
        .bind(self.root().workspace_id.0)
        .bind(thread.0)
        .bind(before.map_or(i64::MAX, |before| before.0))
        .fetch_optional(&self.database.pool)
        .await?;

        Ok(waits.is_some())
    }

    /// Commits one harness batch to `thread`, one of the tree's, in a single statement, only if
    /// its log is unchanged since the worker read it through `read_through`: the entries in
    /// order, and a workspace event for every workspace request, each taking the next place in
    /// the workspace's queue. An empty batch still writes one `log` row with `null` data,
    /// recording that the harness consumed the log. With `release`, the lease ends in the same
    /// transaction.
    #[instrument(skip_all, ret)]
    pub async fn commit(
        &self,
        thread: ThreadId,
        read_through: EventId,
        mut entries: Vec<NewEntry>,
        release: bool,
    ) -> Result<Commit> {
        let committed = entries.len();
        if entries.is_empty() {
            entries.push(NewEntry::Log {
                data: Value::Null,
                harness_time: None,
            });
        }
        let count = entries.len() as i64;
        let mut types = Vec::with_capacity(entries.len());
        let mut targets = Vec::with_capacity(entries.len());
        let mut data = Vec::with_capacity(entries.len());
        let mut harness_times = Vec::with_capacity(entries.len());
        for entry in entries {
            match entry {
                NewEntry::Log {
                    data: logged,
                    harness_time,
                } => {
                    types.push(EntryType::Log.as_sql());
                    targets.push(None);
                    data.push(logged.to_string());
                    harness_times.push(harness_time);
                }
                NewEntry::Request {
                    target,
                    data: requested,
                } => {
                    types.push(EntryType::Request.as_sql());
                    targets.push(Some(target.as_sql()));
                    data.push(requested.to_string());
                    harness_times.push(None);
                }
            }
        }
        // `position` counts the batch's entries from 1, and `queued` its workspace requests
        // through each entry. The root's row is locked while the batch commits, so a rollback
        // that takes the lease waits for it or fences it.
        let mut transaction = self.database.pool.begin().await?;
        let row = sqlx::query(
            "WITH entries AS ( \
                 SELECT position, type, target, data, harness_time, \
                     COUNT(*) FILTER (WHERE target = 'workspace') \
                         OVER (ORDER BY position) AS queued \
                 FROM UNNEST($4::TEXT[], $5::TEXT[], $6::TEXT[], $9::BIGINT[]) \
                     WITH ORDINALITY AS entry (type, target, data, harness_time, position)), \
             thread AS ( \
                 UPDATE threads SET next_event_id = next_event_id + $7 \
                 WHERE id = $1 AND next_event_id = $3 AND EXISTS ( \
                     SELECT 1 FROM threads r \
                     WHERE r.id = $8 AND r.lease_token = $2 AND r.lease_owner IS NOT NULL \
                     FOR SHARE) \
                 RETURNING workspace_id, next_event_id - $7 AS first), \
             queue AS ( \
                 UPDATE workspaces SET next_sequence_index = next_sequence_index + requests.count \
                 FROM (SELECT COUNT(*) AS count FROM entries WHERE target = 'workspace') requests \
                 WHERE id = (SELECT workspace_id FROM thread) AND requests.count > 0 \
                 RETURNING next_sequence_index - requests.count AS first), \
             logged AS ( \
                 INSERT INTO thread_log \
                     (thread_id, event_id, type, target, event_data, harness_time, issuer) \
                 SELECT $1, thread.first + entries.position - 1, entries.type, entries.target, \
                     entries.data, entries.harness_time, 'harness' \
                 FROM thread, entries), \
             queued AS ( \
                 INSERT INTO workspace_events \
                     (workspace_id, sequence_index, thread_id, request_event_id) \
                 SELECT thread.workspace_id, queue.first + entries.queued - 1, $1, \
                     thread.first + entries.position - 1 \
                 FROM thread, queue, entries WHERE entries.target = 'workspace') \
             SELECT first FROM thread",
        )
        .bind(thread.0)
        .bind(self.token)
        .bind(read_through.0 + 1)
        .bind(types)
        .bind(targets)
        .bind(data)
        .bind(count)
        .bind(self.root().id.0)
        .bind(harness_times)
        .fetch_optional(&mut *transaction)
        .await?;
        let Some(row) = row else {
            drop(transaction);
            return self.rejection().await;
        };
        let first = row.try_get::<i64, _>("first")?;
        if release {
            self.end(&mut transaction).await?;
        }
        transaction.commit().await?;

        Ok(Commit::Committed {
            ids: (first..first + committed as i64).map(EventId).collect(),
            through: EventId(first + count - 1),
        })
    }

    /// Ends the lease without writing anything else. Does nothing if it's no longer held.
    pub async fn release(&self) -> Result<()> {
        let mut connection = self.database.pool.acquire().await?;

        self.end(&mut connection).await
    }

    /// Creates `child`, a thread the harness started under one of the tree's threads, unless the
    /// lease is no longer held, which returns `None`. The child joins the tree, so this lease
    /// covers it, but isn't among [`Self::threads`].
    pub async fn create_child(&self, child: &NewThread) -> Result<Option<ThreadId>> {
        let mut transaction = self.database.pool.begin().await?;
        let held = sqlx::query(
            "SELECT id FROM threads \
             WHERE id = $1 AND lease_token = $2 AND lease_owner IS NOT NULL FOR SHARE",
        )
        .bind(self.root().id.0)
        .bind(self.token)
        .fetch_optional(&mut *transaction)
        .await?;
        if held.is_none() {
            return Ok(None);
        }
        let id = child.insert(&mut *transaction, 1, None).await?;
        transaction.commit().await?;

        Ok(Some(id))
    }

    /// Ends the lease on `connection`, inside its transaction when it has one.
    async fn end(&self, connection: &mut sqlx::PgConnection) -> Result<()> {
        sqlx::query(
            "UPDATE threads SET lease_owner = NULL, lease_expiration = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(self.root().id.0)
        .bind(self.token)
        .execute(connection)
        .await?;

        Ok(())
    }

    /// Why a commit's guarded update matched nothing: the lease is gone, or the log moved on.
    async fn rejection(&self) -> Result<Commit> {
        let held = sqlx::query(
            "SELECT id FROM threads \
             WHERE id = $1 AND lease_token = $2 AND lease_owner IS NOT NULL",
        )
        .bind(self.root().id.0)
        .bind(self.token)
        .fetch_optional(&self.database.pool)
        .await?;

        Ok(match held {
            Some(_) => Commit::Stale,
            None => Commit::LeaseLost,
        })
    }
}
