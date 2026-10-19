//! The harness manager: claims trees of threads with work, opens each one's harness from the log
//! in a harness microVM of its own, and commits what the harness does while answering what it
//! asks for from the log. It meets the other units only through the database. Start at [`run`].
//!
//! A tree is a root thread and the children its harness started, under one lease. Driving one
//! ([`drive`]) loops over the tree's [`Next`] and the rows other units append to its threads'
//! logs:
//!
//! - The harness's rows are committed to their thread, each `log` row with its `harness_time`.
//! - A call's request is committed, and the call is answered with the response its log gets.
//!   A model or client request that the workspace's consistency makes wait gets a checkpoint
//!   request ahead of it, as [`TreeLease::waits_for_checkpoint`] decides, and isn't pending
//!   until the checkpoint is answered. Workspace results reach the harness only from the log,
//!   so only once the workspace's consistency let it write them. A standard thread's model
//!   call is sent upstream by [`standard`].
//! - A child is created in the database when the harness asks.
//! - User messages and interrupts are delivered as they arrive.
//! - Once the tree is idle, the rows it was given are marked consumed, the lease is released
//!   and the tree is frozen.
//!
//! A commit that finds its thread's log moved on reads the new rows, hands them on, and
//! commits again: the harness's rows don't depend on what it hasn't seen. A lost lease, a
//! rollback or any error drops the tree, microVM and all; the next claim opens it from the log.
//!
//! Known gaps:
//! - A user message counts as consumed once a harness row follows it, even if the harness
//!   hadn't recorded the message yet when the tree was dropped, so such a message is lost.
//! - The workspace service doesn't answer `operation` requests yet, so a Codex tree's commands
//!   and file operations fail in the workspace.
mod standard;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
};

use anyhow::{Context, Result};
use chrono::Utc;
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use reqwest::Client;
use serde_json::Value;
use tokio::time::{Instant, interval_at};
use tracing::instrument;

use self::standard::Upstream;
use super::{
    Assets, HarnessType,
    codex::{CodexHarness, Login},
    contract::{
        ChildThread, Harness, HarnessLog, LogEntry, LogRow, Next, Request, Response, ThreadLog,
        ThreadRequest, Tree,
    },
    firecracker::{HARNESS, MicroVm},
    relay::Call,
};
use crate::{
    database::{
        self, Commit, Database, EventId, HarnessEndpoint, ModelCaller, NewEntry, NewThread, Signal,
        Target, ThreadId, ThreadMetadata, ThreadRecord, TreeLease,
    },
    timing::{TREE_LEASE, TREE_RENEW_INTERVAL},
    tools::{WorkspaceRequest, WorkspaceTool},
};

/// Log rows read per query.
const PAGE: i64 = 500;

/// The harness manager's flags. They carry a `harness-` prefix so every unit's flags fit in one
/// command.
#[derive(Debug, clap::Args)]
pub struct HarnessManagerArgs {
    /// The `harness.json` that `src/harness/image/build.py` writes, naming the Firecracker, guest
    /// kernel and root filesystem every harness microVM runs from.
    #[arg(long, env = "HAAS_HARNESS_ASSETS")]
    harness_assets: PathBuf,
    /// Where threads on the standard endpoint send their model calls: the base URL of a
    /// Responses API.
    #[arg(
        long,
        env = "HAAS_HARNESS_MODEL_URL",
        default_value = "https://api.openai.com/v1"
    )]
    harness_model_url: String,
    /// The API key that signs the standard endpoint's model calls. It stays on this machine:
    /// the manager adds it to each call, and no harness microVM sees it.
    #[arg(long, env = "HAAS_HARNESS_API_KEY", hide_env_values = true)]
    harness_api_key: Option<String>,
    /// The `auth.json` a `codex login` wrote, whose login signs the model calls of Codex threads
    /// on the proprietary endpoint. Each tree's microVM gets a copy, and Codex's token refreshes
    /// are written back to it.
    #[arg(long, env = "HAAS_HARNESS_CODEX_AUTH")]
    harness_codex_auth: Option<PathBuf>,
}

/// What the manager runs trees with, beside the database and the HTTP client.
struct Harnesses {
    assets: Assets,
    codex: CodexHarness,
    upstream: Upstream,
}

/// Claims every tree with work as it appears and drives each one on a task of its own, until
/// the database fails. A tree whose drive fails logs the failure and keeps its lease until it
/// expires, so another claim opens it again from its log.
///
/// # Errors
/// The assets can't be read, or the database fails while claiming.
pub async fn run(database: Database, args: HarnessManagerArgs) -> Result<()> {
    let harnesses = Arc::new(Harnesses {
        assets: Assets::load(&args.harness_assets)?,
        codex: CodexHarness {
            login: args.harness_codex_auth.map(|auth| Login { auth }),
        },
        upstream: Upstream {
            url: args.harness_model_url,
            key: args.harness_api_key,
        },
    });
    let client = Client::builder()
        .build()
        .context("build the model call client")?;
    let owner = format!("harness-manager-{}", uuid::Uuid::new_v4());
    let mut changes = database.subscribe();
    loop {
        let checked_at = Utc::now();
        let Some(lease) = database.claim_tree(&owner, TREE_LEASE).await? else {
            let expiry = database.next_thread_lease_expiry(checked_at).await?;
            changes
                .changed(|signal| matches!(signal, Signal::Thread { .. }), expiry)
                .await?;
            continue;
        };
        let database = database.clone();
        let harnesses = harnesses.clone();
        let client = client.clone();
        tokio::spawn(async move {
            let root = lease.root().id;
            if let Err(error) = keep(&lease, &database, &harnesses, &client).await {
                tracing::error!("Tree {}: {error:#}", root.0);
            }
        });
    }
}

/// Drives the claimed tree with its harness while renewing its lease, and returns once the tree
/// is frozen or dropped. Once a renewal finds the lease lost, the tree is dropped wherever it
/// is, as another manager may hold it by then.
///
/// # Errors
/// The database fails while renewing, or the drive fails.
async fn keep(
    lease: &TreeLease,
    database: &Database,
    harnesses: &Harnesses,
    client: &Client,
) -> Result<()> {
    let driven = async {
        match lease.root().harness {
            HarnessType::Codex => drive(&harnesses.codex, lease, database, harnesses, client).await,
            HarnessType::Hermes => anyhow::bail!("HaaS runs no Hermes harness yet"),
        }
    };
    tokio::select! {
        biased;
        driven = driven => driven,
        lost = renew(lease) => lost,
    }
}

/// Renews `lease` every [`TREE_RENEW_INTERVAL`], and returns once a renewal finds it lost.
///
/// # Errors
/// The database fails while renewing.
async fn renew(lease: &TreeLease) -> Result<()> {
    let mut renewals = interval_at(Instant::now() + TREE_RENEW_INTERVAL, TREE_RENEW_INTERVAL);
    loop {
        renewals.tick().await;
        if !lease.renew(TREE_LEASE).await? {
            return Ok(());
        }
    }
}

/// A tree being driven: the lease, and what the manager knows of the tree's logs.
struct Driven<'a> {
    lease: &'a TreeLease,
    database: &'a Database,
    /// Each of the tree's threads as it was created.
    threads: HashMap<ThreadId, ThreadRecord>,
    /// The last row read in each thread's log.
    read_through: HashMap<ThreadId, EventId>,
    /// The harness's last row in each thread's log.
    harness_through: HashMap<ThreadId, EventId>,
    /// The calls waiting for their answer, by their thread and request.
    calls: HashMap<(ThreadId, EventId), Call<ThreadRequest, Response>>,
}

/// What reading a log found besides answers.
enum Read {
    /// User messages and interrupts, in order, by thread.
    Delivered(Vec<(ThreadId, Response)>),
    /// A rollback took the lease and shortened a log.
    RolledBack,
}

/// What a commit did.
enum Committed {
    /// The rows are in the log, with these IDs, and these user messages and interrupts arrived
    /// before them.
    Rows {
        ids: Vec<EventId>,
        delivered: Vec<(ThreadId, Response)>,
    },
    /// The lease is gone: another worker or a rollback took it.
    Lost,
}

/// Opens the tree from its logs in a fresh microVM, delivers what arrived since its harness last
/// wrote, then drives it (see the module's documentation) until it is frozen or dropped.
///
/// # Errors
/// The database fails, or the harness fails to open or run the tree.
#[instrument(skip_all)]
async fn drive<H: Harness>(
    harness: &H,
    lease: &TreeLease,
    database: &Database,
    harnesses: &Harnesses,
    client: &Client,
) -> Result<()> {
    let mut changes = database.subscribe();
    let mut driven = Driven {
        lease,
        database,
        threads: HashMap::new(),
        read_through: HashMap::new(),
        harness_through: HashMap::new(),
        calls: HashMap::new(),
    };
    let mut logs = Vec::new();
    let mut undelivered = Vec::new();
    for record in lease.threads() {
        let consumed = lease.consumed_through(record.id);
        let stored = read_stored(database, record.id, EventId(0)).await?;
        let read_through = stored.last().map_or(EventId(0), |row| row.event_id);
        let rows: Vec<LogRow> = stored.into_iter().filter_map(LogRow::from_stored).collect();
        for row in rows.iter().filter(|row| row.id > consumed) {
            if let LogEntry::Response {
                response: response @ (Response::UserMessage { .. } | Response::Interrupt { .. }),
                responds_to: None,
            } = &row.entry
            {
                undelivered.push((record.id, response.clone()));
            }
        }
        driven.threads.insert(record.id, record.clone());
        driven.read_through.insert(record.id, read_through);
        driven.harness_through.insert(record.id, consumed);
        logs.push(ThreadLog {
            record: record.clone(),
            rows,
        });
    }
    let microvm = MicroVm::boot(&harnesses.assets, HARNESS).await?;
    let mut tree = harness.open(microvm, logs).await?;
    for (thread, response) in undelivered {
        tree.deliver(thread, response).await?;
    }

    let mut sending: FuturesUnordered<BoxFuture<'_, Result<()>>> = FuturesUnordered::new();
    loop {
        let threads: HashSet<ThreadId> = driven.threads.keys().copied().collect();
        tokio::select! {
            next = tree.next() => {
                let delivered = match next? {
                    Next::Logs { thread, logs } => {
                        let entries = logs.iter().map(HarnessLog::to_stored).collect();
                        match driven.commit(thread, entries).await? {
                            Committed::Rows { delivered, .. } => delivered,
                            Committed::Lost => return Ok(()),
                        }
                    }
                    Next::Call(call) => {
                        let ThreadRequest { thread, request, native } = &call.request;
                        let thread = *thread;
                        let target = request.target();
                        let mut entries = Vec::new();
                        if matches!(target, Target::Model | Target::Client)
                            && lease.waits_for_checkpoint(thread, target, None).await?
                        {
                            let checkpoint = Request::Workspace(WorkspaceRequest {
                                tool: WorkspaceTool::Checkpoint,
                                checkpoint: false,
                            });
                            entries.push(checkpoint.to_stored(&Value::Null));
                        }
                        entries.push(request.to_stored(native));
                        let (ids, delivered) = match driven.commit(thread, entries).await? {
                            Committed::Rows { ids, delivered } => (ids, delivered),
                            Committed::Lost => return Ok(()),
                        };
                        let id = *ids.last().expect("the request was committed");
                        if let Request::Model { body } = &call.request.request
                            && driven.threads[&thread].metadata.model_calls
                                == (ModelCaller::Harness {
                                    endpoint: HarnessEndpoint::Standard,
                                })
                        {
                            let body = body.clone();
                            sending.push(Box::pin(async move {
                                harnesses
                                    .upstream
                                    .answer(client, database, lease, thread, id, &body)
                                    .await
                            }));
                        }
                        driven.calls.insert((thread, id), call);
                        delivered
                    }
                    Next::Child(call) => {
                        let Some(child) = driven.create_child(&call.request).await? else {
                            return Ok(());
                        };
                        call.answer(child);
                        Vec::new()
                    }
                    Next::Idle => match driven.finish().await? {
                        Some(delivered) if delivered.is_empty() => {
                            lease.release().await?;
                            return tree.freeze().await;
                        }
                        Some(delivered) => delivered,
                        None => return Ok(()),
                    },
                };
                for (thread, response) in delivered {
                    tree.deliver(thread, response).await?;
                }
            }
            changed = changes.changed(
                |signal| matches!(signal, Signal::Thread { thread, .. } if threads.contains(&thread)),
                None,
            ) => {
                changed?;
                for thread in threads {
                    match driven.read(thread).await? {
                        Read::Delivered(delivered) => {
                            for (thread, response) in delivered {
                                tree.deliver(thread, response).await?;
                            }
                        }
                        Read::RolledBack => return Ok(()),
                    }
                }
            }
            Some(sent) = sending.next() => sent?,
        }
    }
}

impl Driven<'_> {
    /// Commits `entries` to `thread`, after reading and handing on whatever its log gained since
    /// it was last read.
    ///
    /// # Errors
    /// The database fails.
    async fn commit(&mut self, thread: ThreadId, entries: Vec<NewEntry>) -> Result<Committed> {
        let mut delivered = Vec::new();
        loop {
            let read_through = self.read_through[&thread];
            match self
                .lease
                .commit(thread, read_through, entries.clone(), false)
                .await?
            {
                Commit::Committed { ids, through } => {
                    self.read_through.insert(thread, through);
                    self.harness_through.insert(thread, through);
                    return Ok(Committed::Rows { ids, delivered });
                }
                Commit::Stale => match self.read(thread).await? {
                    Read::Delivered(arrived) => delivered.extend(arrived),
                    Read::RolledBack => return Ok(Committed::Lost),
                },
                Commit::LeaseLost => return Ok(Committed::Lost),
            }
        }
    }

    /// Reads what `thread`'s log gained since it was last read: answers go to their calls, and
    /// user messages and interrupts are returned for the tree.
    ///
    /// # Errors
    /// The database fails.
    async fn read(&mut self, thread: ThreadId) -> Result<Read> {
        let stored = read_stored(self.database, thread, self.read_through[&thread]).await?;
        let Some(last) = stored.last() else {
            return Ok(Read::Delivered(Vec::new()));
        };
        self.read_through.insert(thread, last.event_id);
        let mut delivered = Vec::new();
        for row in stored.into_iter().filter_map(LogRow::from_stored) {
            match row.entry {
                LogEntry::Response {
                    response,
                    responds_to: Some(request),
                } => {
                    // An answer to a request no call waits on was for the tree before this one.
                    if let Some(call) = self.calls.remove(&(thread, request)) {
                        call.answer(response);
                    }
                }
                LogEntry::Response {
                    response,
                    responds_to: None,
                } => delivered.push((thread, response)),
                LogEntry::Rollback { .. } => return Ok(Read::RolledBack),
                LogEntry::Request { .. } | LogEntry::Log { .. } => {}
            }
        }
        Ok(Read::Delivered(delivered))
    }

    /// Creates the child the harness started, in its parent's workspace and with its parent's
    /// harness, tools, model and model caller, one level deeper. `None` once the lease is gone.
    ///
    /// # Errors
    /// The database fails.
    async fn create_child(&mut self, child: &ChildThread) -> Result<Option<ThreadId>> {
        let parent = self.threads[&child.parent].clone();
        let new = NewThread {
            parent_thread_id: Some(parent.id),
            workspace_id: parent.workspace_id,
            harness: parent.harness,
            system_prompt: None,
            available_tools: parent.available_tools.clone(),
            metadata: ThreadMetadata {
                model: parent.metadata.model.clone(),
                name: child.name.clone(),
                agent: child.agent.clone(),
                reasoning_effort: parent.metadata.reasoning_effort.clone(),
                depth: parent.metadata.depth + 1,
                model_calls: parent.metadata.model_calls,
            },
        };
        let Some(id) = self.lease.create_child(&new).await? else {
            return Ok(None);
        };
        let record = ThreadRecord {
            id,
            parent_thread_id: new.parent_thread_id,
            workspace_id: new.workspace_id,
            harness: new.harness,
            alive: true,
            system_prompt: new.system_prompt,
            available_tools: new.available_tools,
            metadata: new.metadata,
        };
        self.threads.insert(id, record);
        self.read_through.insert(id, EventId(0));
        self.harness_through.insert(id, EventId(0));
        Ok(Some(id))
    }

    /// Marks consumed, with an empty batch, every row read after the harness's last in each
    /// thread, so that a claim finds no work in them: the user messages and interrupts that
    /// arrived meanwhile are returned instead, and the tree is no longer idle. `None` once the
    /// lease is gone.
    ///
    /// # Errors
    /// The database fails.
    async fn finish(&mut self) -> Result<Option<Vec<(ThreadId, Response)>>> {
        let mut delivered = Vec::new();
        let threads: Vec<ThreadId> = self.threads.keys().copied().collect();
        for thread in threads {
            if self.read_through[&thread] == self.harness_through[&thread] {
                continue;
            }
            match self.commit(thread, Vec::new()).await? {
                Committed::Rows {
                    delivered: arrived, ..
                } => delivered.extend(arrived),
                Committed::Lost => return Ok(None),
            }
        }
        Ok(Some(delivered))
    }
}

/// Every log row of `thread` after `after`, as stored.
///
/// # Errors
/// The database fails.
async fn read_stored(
    database: &Database,
    thread: ThreadId,
    after: EventId,
) -> Result<Vec<database::LogRow>> {
    let mut rows = Vec::new();
    let mut after = after;
    loop {
        let page = database.read_log(thread, after, PAGE).await?;
        let full = page.len() as i64 == PAGE;
        after = page.last().map_or(after, |row| row.event_id);
        rows.extend(page);
        if !full {
            return Ok(rows);
        }
    }
}
