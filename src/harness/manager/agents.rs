//! The agent answerer: answers subagent requests (`Target::Thread`) and tells a parent each time
//! its child's turn ends. It runs beside the parent module's claim loop but never calls into
//! the drive loop: whenever a commit changes a thread or workspace, it reads the database for
//! unanswered requests and new child log rows. A child is a thread, and its status comes from
//! its own log. Start at [`run`].

#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use anyhow::Result;

use super::{harness_rows, log_row, read_stored};
use crate::{
    database::{Database, EventId, NewThread, PendingRequest, Target, ThreadId, ThreadMetadata},
    harness::{
        ContentKind, Event, HarnessType, TurnOutcome,
        codex::CodexHarness,
        contract::{Harness, LogEntry, LogRow, Request, Response},
        opencode::OpenCodeHarness,
    },
    tools::{AgentInput, AgentRequest, AgentResponse, AgentSpawn, AgentState, AgentStatus, Fork},
};

/// Answers subagent requests and notifies parents until the database fails.
///
/// # Errors
/// - The database fails.
pub(super) async fn run(database: Database) -> Result<()> {
    let mut answerer = Answerer::default();
    let mut changes = database.subscribe();
    loop {
        answerer.catch_up(&database).await?;
        changes.changed(|_| true, answerer.next_timeout()).await?;
    }
}

/// What the answerer remembers between catch-ups. Losing it costs nothing but time: a restarted
/// answerer restarts each wait's timeout and recounts each child's finished turns.
#[derive(Default)]
struct Answerer {
    /// When each unanswered wait times out, counted from when it was first seen; `None` for a
    /// wait without a timeout.
    waits: HashMap<(ThreadId, EventId), Option<Instant>>,
    /// How far each alive child's log has been read for finished turns.
    children: HashMap<ThreadId, EventId>,
}

impl Answerer {
    /// When the first unanswered wait times out, if any has a timeout.
    fn next_timeout(&self) -> Option<Instant> {
        self.waits.values().flatten().min().copied()
    }

    async fn catch_up(&mut self, database: &Database) -> Result<()> {
        let requests = database.pending_requests(None, &[Target::Thread]).await?;
        let open: HashSet<_> = requests
            .iter()
            .map(|pending| (pending.thread_id, pending.request))
            .collect();
        self.waits.retain(|wait, _| open.contains(wait));
        for pending in &requests {
            self.answer(database, pending).await?;
        }
        self.notify(database).await
    }

    /// Answers one request, or leaves a wait whose condition doesn't hold yet for a later catch-up.
    ///
    /// # Assumptions
    /// - Every `Target::Thread` request is an agent request: the harness manager writes that
    ///   target for nothing else.
    async fn answer(&mut self, database: &Database, pending: &PendingRequest) -> Result<()> {
        let (Request::Agent(request), _) = Request::from_stored(pending.data.clone())? else {
            unreachable!("only agent requests target a thread");
        };
        let caller = pending.thread_id;
        let id = pending.request;
        match request {
            AgentRequest::Spawn(spawn) => answer_spawn(database, caller, id, &spawn).await,
            AgentRequest::Interact { thread, input } => {
                let closed = closed(database, caller).await?;
                let previous = state(database, thread, &closed).await?.status;
                let message = match &input {
                    AgentInput::Message { text, start_turn } if text.is_empty() && !start_turn => {
                        None
                    }
                    AgentInput::Message { text, start_turn } => {
                        Some(Response::Agent(AgentResponse::Message {
                            from: caller,
                            text: text.clone(),
                            start_turn: *start_turn,
                        }))
                    }
                    AgentInput::Close if previous != AgentStatus::Running => None,
                    AgentInput::Interrupt | AgentInput::Close => Some(Response::Interrupt {
                        idempotency_key: None,
                    }),
                };
                let message = message.map(serde_json::to_value).transpose()?;
                let is_message = matches!(input, AgentInput::Message { .. });
                database
                    .interact(caller, id, thread, message.as_ref(), |written| {
                        let answer = AgentResponse::Interacted {
                            previous,
                            message: written.filter(|_| is_message),
                        };
                        Ok(serde_json::to_value(Response::Agent(answer))?)
                    })
                    .await?;
                Ok(())
            }
            AgentRequest::Wait {
                threads,
                timeout_ms,
            } => {
                let times_out = *self.waits.entry((caller, id)).or_insert_with(|| {
                    timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms))
                });
                let closed = closed(database, caller).await?;
                let mut updates = Vec::new();
                for thread in threads {
                    let state = state(database, thread, &closed).await?;
                    if state.status != AgentStatus::Running {
                        updates.push(state);
                    }
                }
                let timed_out =
                    updates.is_empty() && times_out.is_some_and(|at| at <= Instant::now());
                if updates.is_empty() && !timed_out {
                    return Ok(());
                }
                self.waits.remove(&(caller, id));
                respond(
                    database,
                    caller,
                    Some(id),
                    AgentResponse::Waited { updates, timed_out },
                )
                .await
            }
            AgentRequest::List => {
                let closed = closed(database, caller).await?;
                let mut agents = Vec::new();
                for child in database.children(Some(caller), false).await? {
                    agents.push(state(database, child.id, &closed).await?);
                }
                respond(database, caller, Some(id), AgentResponse::Listed { agents }).await
            }
        }
    }

    /// Tells each alive child's parent about every turn the child finished since the last catch-up.
    /// A child seen for the first time is caught up by comparing its finished turns with the
    /// notices its parent already has.
    async fn notify(&mut self, database: &Database) -> Result<()> {
        for child in database.children(None, true).await? {
            let parent = child.parent_thread_id.expect("an alive child has a parent");
            let seen = self.children.get(&child.id).copied();
            // A forked child's copied turns are its parent's, not its own.
            let start = seen.or(child.metadata.forked_through).unwrap_or(EventId(0));
            let rows = read_stored(database, child.id, start)
                .await?
                .into_iter()
                .map(log_row)
                .collect::<Result<Vec<_>>>()?;
            let finished = rows
                .iter()
                .filter(|row| {
                    matches!(
                        row.entry,
                        LogEntry::Log {
                            event: Some(Event::TurnFinished { .. }),
                            ..
                        }
                    )
                })
                .count();
            let unnotified = match seen {
                Some(_) => finished,
                None => finished.saturating_sub(notices(database, parent, child.id).await?),
            };
            let read_through = rows.last().map_or(start, |row| row.id);
            self.children.insert(child.id, read_through);
            for _ in 0..unnotified {
                let state = state(database, child.id, &HashSet::new()).await?;
                respond(database, parent, None, AgentResponse::Notify(state)).await?;
            }
        }
        Ok(())
    }
}

/// Creates the spawn's child and answers the spawn in one transaction. The child takes its
/// parent's harness, prompt, tools and workspace, the spawn's model and reasoning effort, or
/// else the parent's, and the spawn's prompt as its first message. A fork first copies the
/// parent's rows that its harness's [`Harness::fork`] keeps.
///
/// # Assumptions
/// - The parent exists: threads are never deleted.
/// - The parent's harness can make the spawn's fork: only Codex asks for one, and only a full
///   fork.
async fn answer_spawn(
    database: &Database,
    caller: ThreadId,
    request: EventId,
    spawn: &AgentSpawn,
) -> Result<()> {
    let parent = database
        .thread(caller)
        .await?
        .expect("a thread with a request exists");
    let forked = match spawn.fork {
        Fork::None => Vec::new(),
        fork => {
            let stored = read_stored(database, caller, EventId(0)).await?;
            let history = harness_rows(stored.clone())?;
            let kept = match parent.harness {
                HarnessType::OpenCode => OpenCodeHarness::fork(&history, fork),
                HarnessType::Codex => CodexHarness::fork(&history, fork),
            };
            let kept = kept.expect("only Codex asks for a fork, and only a full one");
            let kept: HashSet<_> = kept.iter().map(|row| row.id).collect();
            stored
                .into_iter()
                .filter(|row| kept.contains(&row.event_id))
                .collect()
        }
    };
    let child = NewThread {
        parent_thread_id: Some(parent.id),
        workspace_id: parent.workspace_id,
        harness: parent.harness,
        system_prompt: parent.system_prompt,
        available_tools: parent.available_tools,
        metadata: ThreadMetadata {
            model: spawn.model.clone().unwrap_or(parent.metadata.model),
            name: spawn.name.clone(),
            agent: spawn.agent_type.clone(),
            reasoning_effort: spawn
                .reasoning_effort
                .clone()
                .or(parent.metadata.reasoning_effort),
            forked_through: forked.last().map(|row| row.event_id),
            depth: parent.metadata.depth + 1,
            model_calls: parent.metadata.model_calls,
        },
    };
    let prompt = serde_json::to_value(Response::UserMessage {
        text: spawn.prompt.clone(),
        idempotency_key: None,
    })?;
    database
        .spawn(caller, request, &child, &forked, &prompt, |thread| {
            let answer = AgentResponse::Spawned { thread };
            Ok(serde_json::to_value(Response::Agent(answer))?)
        })
        .await?;
    Ok(())
}

/// The threads `caller` closed and hasn't messaged since, from its answered interactions. A
/// close is the caller's view: the closed thread itself only sees an interrupt.
async fn closed(database: &Database, caller: ThreadId) -> Result<HashSet<ThreadId>> {
    let log = read_stored(database, caller, EventId(0))
        .await?
        .into_iter()
        .map(log_row)
        .collect::<Result<Vec<_>>>()?;
    let answered: HashSet<_> = log
        .iter()
        .filter_map(|row| match row.entry {
            LogEntry::Response { responds_to, .. } => responds_to,
            _ => None,
        })
        .collect();
    let mut closed = HashSet::new();
    for row in &log {
        let LogEntry::Request {
            request: Request::Agent(AgentRequest::Interact { thread, input }),
            ..
        } = &row.entry
        else {
            continue;
        };
        if !answered.contains(&row.id) {
            continue;
        }
        match input {
            AgentInput::Close => {
                closed.insert(*thread);
            }
            AgentInput::Message { .. } => {
                closed.remove(thread);
            }
            AgentInput::Interrupt => {}
        }
    }
    Ok(closed)
}

/// How many notices about `child` are in `parent`'s log.
async fn notices(database: &Database, parent: ThreadId, child: ThreadId) -> Result<usize> {
    let log = read_stored(database, parent, EventId(0))
        .await?
        .into_iter()
        .map(log_row)
        .collect::<Result<Vec<_>>>()?;
    Ok(log
        .iter()
        .filter(|row| {
            matches!(
                &row.entry,
                LogEntry::Response {
                    response: Response::Agent(AgentResponse::Notify(state)),
                    ..
                } if state.thread == child
            )
        })
        .count())
}

/// `thread`'s state as a caller that closed `closed` sees it, named as its metadata names it.
async fn state(
    database: &Database,
    thread: ThreadId,
    closed: &HashSet<ThreadId>,
) -> Result<AgentState> {
    let status = if closed.contains(&thread) {
        AgentStatus::Closed
    } else {
        status(
            &read_stored(database, thread, EventId(0))
                .await?
                .into_iter()
                .map(log_row)
                .collect::<Result<Vec<_>>>()?,
        )
    };
    let name = database
        .thread(thread)
        .await?
        .and_then(|record| record.metadata.name);
    Ok(AgentState {
        thread,
        name,
        status,
    })
}

/// A thread's status from its own log. It is running while a turn is open or while input that
/// starts a turn has arrived since its last turn finished, including while its harness prepares
/// that turn without having started it. Otherwise its last turn's outcome decides, with the
/// last assistant text as a completed turn's answer.
fn status(log: &[LogRow]) -> AgentStatus {
    let mut finished_last = EventId(0);
    let mut input_last = EventId(0);
    let mut open = false;
    let mut outcome = None;
    let mut answer = None;
    for row in log {
        match &row.entry {
            LogEntry::Log { event, .. } => match event {
                Some(Event::TurnStarted) => {
                    open = true;
                    answer = None;
                }
                Some(Event::TurnFinished { outcome: finished }) => {
                    open = false;
                    finished_last = row.id;
                    outcome = Some(finished.clone());
                }
                Some(Event::Content {
                    kind: ContentKind::Text,
                    text,
                    ..
                }) => answer = Some(text.clone()),
                _ => {}
            },
            LogEntry::Response {
                response:
                    Response::UserMessage { .. }
                    | Response::Agent(AgentResponse::Message {
                        start_turn: true, ..
                    }),
                ..
            } => input_last = row.id,
            _ => {}
        }
    }
    if open || input_last > finished_last {
        return AgentStatus::Running;
    }
    match outcome {
        None | Some(TurnOutcome::Completed) => AgentStatus::Completed(answer),
        Some(TurnOutcome::Interrupted { .. }) => AgentStatus::Interrupted,
        Some(TurnOutcome::Failed { message }) => AgentStatus::Errored(message),
    }
}

/// Appends `answer` to `thread`'s log. A thread that died or an answer another answerer already
/// wrote takes nothing.
async fn respond(
    database: &Database,
    thread: ThreadId,
    request: Option<EventId>,
    answer: AgentResponse,
) -> Result<()> {
    let answer = serde_json::to_value(Response::Agent(answer))?;
    database.append_response(thread, request, &answer).await?;
    Ok(())
}
