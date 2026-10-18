//! The harness manager: claims threads with work, runs each one's harness session, and commits
//! what the harness returns. It meets the other units through the database, where it reads
//! thread logs and writes harness entries, and the file store, where its harnesses read the
//! images the workspace copied out and `images` stores the images a runtime put in the log. It
//! uses `harness` for the sessions and `database` for the log. Start at [`run`].

mod agents;
mod calls;
mod images;
#[cfg(test)]
mod tests;

use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::{Instant as TokioInstant, interval_at};
use tracing::instrument;

use self::{calls::HarnessCall, images::LogImages};

use crate::{
    database::{
        self, Commit, Database, EntryType, EventId, ModelCaller, NewEntry, Signal, Target,
        ThreadId, ThreadLease,
    },
    file_store::FileStore,
    harness::{
        Event, HarnessType,
        codex::{CodexHarness, CodexHarnessConfig},
        contract::{
            Advanced, Harness, LogEntry, LogRow, Request, Response, ThreadConfiguration,
            ToolDefinition,
        },
        opencode::{OpenCodeHarness, OpenCodeHarnessConfig},
    },
    timing::{THREAD_LEASE, THREAD_RENEW_INTERVAL, instant_at, unix_millis},
    tools::{WorkspaceRequest, WorkspaceTool},
};

/// Log rows read per query.
const PAGE: i64 = 500;

/// The harness manager's flags. They carry a `harness-` prefix so every unit's flags fit in one
/// command.
#[derive(Debug, clap::Args)]
pub struct HarnessManagerArgs {
    /// The patched OpenCode executable, `target/opencode/bin/opencode` after `bun run setup`.
    #[arg(long, env = "HAAS_HARNESS_OPENCODE_BIN")]
    harness_opencode_bin: PathBuf,
    /// The bundled thread plugin, `target/opencode/thread.js` after `bun run build`.
    #[arg(long, env = "HAAS_HARNESS_OPENCODE_PLUGIN")]
    harness_opencode_plugin: PathBuf,
    /// The context limit, in tokens, OpenCode assumes for every model.
    #[arg(long, env = "HAAS_HARNESS_CONTEXT_LIMIT")]
    harness_context_limit: u64,
    /// The output limit, in tokens, OpenCode assumes for every model.
    #[arg(long, env = "HAAS_HARNESS_OUTPUT_LIMIT")]
    harness_output_limit: u64,
    /// A codex-cli to run instead of the pinned build `bun run setup` fetches under the Codex
    /// root; it must be the same pinned version.
    #[arg(long, env = "HAAS_HARNESS_CODEX_BIN")]
    harness_codex_bin: Option<PathBuf>,
    /// Where `bun run setup` ran: Codex's fetched files are under the `directory`
    /// `third_party/codex/release.json` names, relative to it.
    #[arg(long, env = "HAAS_HARNESS_CODEX_ROOT")]
    harness_codex_root: PathBuf,
    /// The `auth.json` a `codex login` wrote, whose login signs the model calls of Codex threads
    /// that make their own. Codex refreshes its tokens in this file.
    #[arg(long, env = "HAAS_HARNESS_CODEX_AUTH")]
    harness_codex_auth: Option<PathBuf>,
    /// Where Codex threads that make their own model calls send them: the base URL of a
    /// Responses API endpoint the Codex login can call.
    #[arg(
        long,
        env = "HAAS_HARNESS_CODEX_MODEL_URL",
        default_value = "https://chatgpt.com/backend-api/codex"
    )]
    harness_codex_model_url: String,
    /// The API key that signs the model calls of OpenCode threads that make their own.
    #[arg(long, env = "HAAS_HARNESS_OPENCODE_API_KEY", hide_env_values = true)]
    harness_opencode_api_key: Option<String>,
    /// Where OpenCode threads that make their own model calls send them: the base URL of a
    /// Responses API endpoint the API key can call.
    #[arg(
        long,
        env = "HAAS_HARNESS_OPENCODE_MODEL_URL",
        default_value = "https://api.openai.com/v1"
    )]
    harness_opencode_model_url: String,
}

/// One running instance of each harness, shared by every thread this manager drives.
#[derive(Clone)]
struct Harnesses {
    opencode: Arc<OpenCodeHarness>,
    codex: Arc<CodexHarness>,
}

/// Starts both harnesses, then claims and drives threads, with the agent answerer beside them,
/// until an error stops either. Each claimed thread runs as its own task; a task that fails
/// logs the failure and lets its lease expire, so another claim reopens the thread from its log.
///
/// # Errors
/// - A harness fails to start, or the database fails while claiming.
pub async fn run(
    database: Database,
    file_store: Arc<dyn FileStore>,
    args: HarnessManagerArgs,
) -> Result<()> {
    let opencode = OpenCodeHarness::start(OpenCodeHarnessConfig {
        binary: args.harness_opencode_bin,
        plugin: args.harness_opencode_plugin,
        context_limit: args.harness_context_limit,
        output_limit: args.harness_output_limit,
        file_store: file_store.clone(),
        api_key: args.harness_opencode_api_key,
        model_url: args.harness_opencode_model_url,
    })
    .await
    .map_err(|()| anyhow!("Start the OpenCode harness"))?;
    let codex = CodexHarness::start(CodexHarnessConfig {
        binary: args.harness_codex_bin,
        root: args.harness_codex_root,
        file_store: file_store.clone(),
        auth: args.harness_codex_auth,
        model_url: args.harness_codex_model_url,
    })
    .await
    .map_err(|()| anyhow!("Start the Codex harness"))?;
    let harnesses = Harnesses {
        opencode: Arc::new(opencode),
        codex: Arc::new(codex),
    };
    let owner = format!("harness-manager-{}", uuid::Uuid::new_v4());
    let client = Client::builder()
        .build()
        .context("Build the model call client")?;
    tokio::select! {
        claimed = claim(&database, &file_store, &client, &harnesses, &owner) => claimed,
        answered = agents::run(database.clone()) => answered,
    }
}

/// Claims every thread with work as it appears and starts a task to drive it.
async fn claim(
    database: &Database,
    file_store: &Arc<dyn FileStore>,
    client: &Client,
    harnesses: &Harnesses,
    owner: &str,
) -> Result<()> {
    let mut changes = database.subscribe();
    loop {
        let checked_at = Utc::now();
        let Some(lease) = database.claim_thread(owner, THREAD_LEASE).await? else {
            let expiry = database.next_thread_lease_expiry(checked_at).await?;
            changes
                .changed(|signal| matches!(signal, Signal::Thread { .. }), expiry)
                .await?;
            continue;
        };
        let database = database.clone();
        let store = file_store.clone();
        let harnesses = harnesses.clone();
        let client = client.clone();
        tokio::spawn(async move {
            let thread = lease.thread().id;
            let driven = match lease.thread().harness {
                HarnessType::OpenCode => {
                    drive(&*harnesses.opencode, lease, &database, &*store, &client).await
                }
                HarnessType::Codex => {
                    drive(&*harnesses.codex, lease, &database, &*store, &client).await
                }
            };
            if let Err(error) = driven {
                tracing::error!("Thread {}: {error:#}", thread.0);
            }
        });
    }
}

/// Runs one claimed thread's session while renewing its lease. Once a renewal finds the lease
/// lost, the session is dropped wherever it is, as another manager may hold the thread by then;
/// the next claim reopens it from the log.
///
/// # Errors
/// The database fails while renewing, or the session fails as [`run_session`] describes.
#[instrument(skip_all, fields(thread = lease.thread().id.0))]
async fn drive<H: Harness>(
    harness: &H,
    lease: ThreadLease,
    database: &Database,
    store: &dyn FileStore,
    client: &Client,
) -> Result<()> {
    tokio::select! {
        biased;
        ran = run_session(harness, &lease, database, store, client) => ran,
        lost = keep_alive(&lease, THREAD_RENEW_INTERVAL, THREAD_LEASE) => lost,
    }
}

/// Runs one claimed thread: opens its session from the log, then advances it with every new
/// row and commits what it returns, until nothing it asked for is unanswered. Then it freezes
/// the session and releases the thread with the final commit. The freeze comes first: a
/// session's harness state is keyed by its thread, so a freeze after the release could discard
/// the session a new claim of the thread has just opened.
///
/// # Steps
/// 1. Read the log. Rows through the harness's last entry rebuild the session; later rows are
///    new to it.
/// 2. Advance with the new rows and the rows of the previous commit, and commit the batch,
///    with a checkpoint request ahead of its first model, client or subagent request that
///    would wait for one.
/// 3. Wait for new rows or the session's wake time, and go back to 2. Checkpoint requests and
///    their answers are never shown to the harness, so a checkpoint's answer alone isn't new.
///    When the harness makes the thread's model calls, it sends the session's live call for
///    its newest model request meanwhile, once the request may be answered (see
///    [`HarnessCall`]). An older model request, or one whose call the session let go of, as
///    after an interrupt, is abandoned and never sent, as a client never answers it.
///
/// A stale commit, a lost lease or a harness error drops the session; the next claim reopens
/// it from the log. Image `data:` URLs in the harness's entries are stored in `store` and
/// committed as references (see [`LogImages`]), which the harness reads back as they are.
///
/// # Errors
/// - The database or file store fails, or the log holds a row the harness contract can't read.
/// - The harness fails to open or advance the session.
async fn run_session<H: Harness>(
    harness: &H,
    lease: &ThreadLease,
    database: &Database,
    store: &dyn FileStore,
    client: &Client,
) -> Result<()> {
    let thread = lease.thread().clone();
    let configuration = ThreadConfiguration {
        system_prompt: thread.system_prompt.clone(),
        tools: Vec::<ToolDefinition>::deserialize(&thread.available_tools)
            .context("Read the thread's tools")?,
        model: thread.metadata.model.clone(),
        name: thread.metadata.name.clone(),
        agent: thread.metadata.agent.clone(),
        reasoning_effort: thread.metadata.reasoning_effort.clone(),
        depth: thread.metadata.depth,
        model_calls: thread.metadata.model_calls,
    };
    let stored = read_stored(database, thread.id, EventId(0)).await?;
    let mut read_through = stored.last().map_or(EventId(0), |row| row.event_id);
    let (history, mut rows): (Vec<_>, Vec<_>) = harness_rows(stored)?
        .into_iter()
        .partition(|row| row.id <= lease.consumed_through());
    let mut unanswered = HashMap::new();
    let mut images = LogImages::default();
    let mut calling = None;
    track(&mut unanswered, &history);
    let Ok(mut session) = harness.open(&configuration, &history).await else {
        lease.release().await?;
        bail!("The harness could not open the session");
    };

    loop {
        track(&mut unanswered, &rows);
        let Ok(Advanced { entries, wake_at }) = harness.advance(&mut session, rows).await else {
            lease.release().await?;
            bail!("The harness could not advance the session");
        };
        let mut batch = Vec::with_capacity(entries.len());
        for entry in &entries {
            let mut new = new_entry(entry)?;
            let (NewEntry::Log(data) | NewEntry::Request { data, .. }) = &mut new;
            images.detach(store, data).await?;
            batch.push(new);
        }
        let checkpoint = checkpoint_position(lease, &batch).await?;
        if let Some(index) = checkpoint {
            let request = Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Checkpoint,
                checkpoint: false,
            });
            let entry = LogEntry::Request {
                request,
                native: Value::Null,
            };
            batch.insert(index, new_entry(&entry)?);
        }
        let asks = entries
            .iter()
            .any(|entry| matches!(entry, LogEntry::Request { .. }));
        let idle = unanswered.is_empty() && !asks && wake_at.is_none();
        if idle {
            // Dropping the session after a failed freeze is all the cleanup there is.
            let _ = harness.freeze(session).await;
            if let Commit::Stale = lease.commit(read_through, batch, true).await? {
                // Something arrived after the session read the log: the next claim reopens it.
                lease.release().await?;
            }
            return Ok(());
        }
        let committed = match lease.commit(read_through, batch, false).await? {
            Commit::Committed { mut ids, through } => {
                read_through = through;
                if let Some(index) = checkpoint {
                    ids.remove(index);
                }
                entries
                    .into_iter()
                    .zip(ids)
                    .map(|(entry, id)| LogRow { id, entry })
                    .collect::<Vec<_>>()
            }
            Commit::Stale => {
                // Something arrived after the session read the log: the next claim reopens it.
                lease.release().await?;
                return Ok(());
            }
            Commit::LeaseLost => return Ok(()),
        };
        track(&mut unanswered, &committed);
        if thread.metadata.model_calls == ModelCaller::Harness {
            calling = harness_call(harness, &session, &unanswered, calling);
        }

        let new = loop {
            let stored = wait(
                database,
                lease,
                read_through,
                wake_at,
                calling.as_mut(),
                store,
                client,
            )
            .await?;
            let Some(last) = stored.last() else {
                // Nothing new: the session's wake time passed.
                break Vec::new();
            };
            read_through = last.event_id;
            let new = harness_rows(stored)?;
            if !new.is_empty() {
                break new;
            }
        };
        if new
            .iter()
            .any(|row| matches!(row.entry, LogEntry::Rollback { .. }))
        {
            // A rollback took the lease and shortened the log; the next claim reopens it.
            return Ok(());
        }
        rows = committed;
        rows.extend(new);
    }
}

/// Where a checkpoint request goes in `batch`: ahead of its first model, client or subagent
/// request that would wait for one, if any. Later requests in the batch follow the checkpoint too.
async fn checkpoint_position(lease: &ThreadLease, batch: &[NewEntry]) -> Result<Option<usize>> {
    for (index, entry) in batch.iter().enumerate() {
        if let NewEntry::Request {
            target: target @ (Target::Model | Target::Client | Target::Thread),
            ..
        } = entry
            && lease.waits_for_checkpoint(*target, None).await?
        {
            return Ok(Some(index));
        }
    }

    Ok(None)
}

/// Renews `lease` for `duration` every `interval`, and returns once a renewal finds it lost.
///
/// # Errors
/// The database fails while renewing.
async fn keep_alive(lease: &ThreadLease, interval: Duration, duration: Duration) -> Result<()> {
    let mut renewals = interval_at(TokioInstant::now() + interval, interval);
    loop {
        renewals.tick().await;
        if !lease.renew(duration).await? {
            return Ok(());
        }
    }
}

/// The call the harness makes for the session's newest unanswered model request: `current`
/// while it is that request's, or a new one when the session holds the runtime's live call for
/// it, and `None` when it holds none.
///
/// # Assumptions
/// - A session's live model call is always for its newest model request.
fn harness_call<'a, H: Harness>(
    harness: &H,
    session: &H::Session,
    unanswered: &HashMap<EventId, Request>,
    current: Option<HarnessCall<'a>>,
) -> Option<HarnessCall<'a>> {
    let (request, body) = unanswered
        .iter()
        .filter_map(|(id, request)| match request {
            Request::Model { body } => Some((*id, body)),
            _ => None,
        })
        .max_by_key(|(id, _)| *id)?;
    let call = harness.native_call(session)?;
    match current {
        Some(current) if current.request() == request => Some(current),
        _ => Some(HarnessCall::new(request, call, body.clone())),
    }
}

/// Waits for log rows after `after` in `lease`'s thread, as stored, or until `wake_at` (Unix
/// milliseconds) passes with none, moving `calling` along meanwhile. A row joining the log or
/// a checkpoint that lets `calling` start is a change to the thread or its workspace.
#[instrument(skip_all)]
async fn wait<'a>(
    database: &'a Database,
    lease: &ThreadLease,
    after: EventId,
    wake_at: Option<u64>,
    mut calling: Option<&mut HarnessCall<'a>>,
    store: &'a dyn FileStore,
    client: &'a Client,
) -> Result<Vec<database::LogRow>> {
    let thread = lease.thread();
    let concerns = |signal| match signal {
        Signal::Thread { thread: id, .. } => id == thread.id,
        Signal::Workspace(workspace) => workspace == thread.workspace_id,
    };
    let deadline = wake_at.map(instant_at);
    let mut changes = database.subscribe();
    loop {
        let rows = read_stored(database, thread.id, after).await?;
        if !rows.is_empty() || wake_at.is_some_and(|wake_at| wake_at <= unix_millis()) {
            return Ok(rows);
        }
        match calling.as_deref_mut() {
            Some(call) => {
                call.start(lease, database, store, client).await?;
                tokio::select! {
                    answered = call.answered() => answered?,
                    changed = changes.changed(concerns, deadline) => changed?,
                }
            }
            None => changes.changed(concerns, deadline).await?,
        }
    }
}

/// Every log row after `after`, as stored.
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

/// Keeps `unanswered` to the request rows among those seen that have no response yet.
fn track(unanswered: &mut HashMap<EventId, Request>, rows: &[LogRow]) {
    for row in rows {
        match &row.entry {
            LogEntry::Request { request, .. } => {
                unanswered.insert(row.id, request.clone());
            }
            LogEntry::Response {
                responds_to: Some(request),
                ..
            } => {
                unanswered.remove(request);
            }
            _ => {}
        }
    }
}

/// Stored rows as the harness reads them: all but checkpoint requests and their answers, and a
/// client's workspace requests and their answers.
///
/// # Errors
/// - A row's `event_data` doesn't fit its type.
fn harness_rows(stored: Vec<database::LogRow>) -> Result<Vec<LogRow>> {
    let mut rows = Vec::with_capacity(stored.len());
    for row in stored {
        if row.issuer == database::Issuer::Client {
            continue;
        }
        let row = log_row(row)?;
        if !row.entry.is_checkpoint() {
            rows.push(row);
        }
    }

    Ok(rows)
}

/// A stored log row as the harness contract reads it.
///
/// # Errors
/// - The row's `event_data` doesn't fit its type, which only a writer outside the contract can
///   cause.
fn log_row(row: database::LogRow) -> Result<LogRow> {
    let data = row.data;
    let entry = match row.entry_type {
        EntryType::Request => {
            let (request, native) = Request::from_stored(data)?;
            LogEntry::Request { request, native }
        }
        EntryType::Response => LogEntry::Response {
            response: Response::deserialize(&data)?,
            responds_to: row.responds_to,
        },
        EntryType::Log => LogEntry::Log {
            event: Option::<Event>::deserialize(&data["event"])?,
            native: Some(data["native"].clone()).filter(|native| !native.is_null()),
        },
        EntryType::Rollback => LogEntry::Rollback {
            from: EventId::deserialize(&data["from"])?,
        },
    };
    Ok(LogRow {
        id: row.event_id,
        entry,
    })
}

/// A harness entry as the database commits it: a request beside its target and its `native`,
/// or a log row, `null` when it has neither an event nor `native`.
///
/// # Errors
/// - The harness returned a response or a rollback, which only other writers add.
fn new_entry(entry: &LogEntry) -> Result<NewEntry> {
    match entry {
        LogEntry::Request { request, native } => {
            let target = match request {
                Request::Model { .. } => Target::Model,
                Request::Workspace(_) => Target::Workspace,
                Request::Agent(_) => Target::Thread,
                Request::Client(_) => Target::Client,
            };
            let mut data = serde_json::to_value(request)?;
            data["native"] = native.clone();
            Ok(NewEntry::Request { target, data })
        }
        LogEntry::Log {
            event: None,
            native: None,
        } => Ok(NewEntry::Log(Value::Null)),
        LogEntry::Log { event, native } => {
            Ok(NewEntry::Log(json!({ "event": event, "native": native })))
        }
        LogEntry::Response { .. } | LogEntry::Rollback { .. } => {
            bail!("A harness returned an entry only other writers add")
        }
    }
}
