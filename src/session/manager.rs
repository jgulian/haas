use crate::harness::HarnessType;
use std::{collections::HashMap, time::Duration};

use super::events;
use crate::{
    database::{
        Database, NewSession, NewThread, SessionId, Thread, ThreadId, ThreadStatus, WorkspaceState,
    },
    harness::manager::{EventCursor, EventStream, HarnessManager, RawEventStream},
    workspace::manager::WorkspaceManager,
};
use crate::{
    harness::{
        event::{ContentKind, Event, TextUpdate, TurnOutcome},
        manager::ThreadOptions,
    },
    tools::{SubAgent, ToolOutput},
};
use anyhow::{Context, Result, ensure};
use tokio::{sync::Mutex, task::JoinHandle, time::timeout};

pub struct SessionManager<W: WorkspaceManager> {
    database: Database,
    harness_managers: HashMap<HarnessType, Box<dyn HarnessManager>>,
    workspace_manager: W,
    collectors: Mutex<HashMap<String, JoinHandle<Result<()>>>>,
}

impl<W: WorkspaceManager> SessionManager<W> {
    pub fn new(
        database: Database,
        harness_managers: HashMap<HarnessType, Box<dyn HarnessManager>>,
        workspace_manager: W,
    ) -> Self {
        Self {
            database,
            harness_managers,
            workspace_manager,
            collectors: Mutex::new(HashMap::new()),
        }
    }

    pub async fn start_session(
        &self,
        harness_type: HarnessType,
        data: W::Data,
    ) -> Result<SessionId> {
        let harness = self
            .harness_managers
            .get(&harness_type)
            .context("Unknown harness type")?;
        let workspaces = &self.workspace_manager;
        let workspace = workspaces.create_workspace(data).await?;
        let workspace_id = workspace.id.clone();

        let mut native_id = None;
        let setup = async {
            let id = harness
                .start_thread(Default::default())
                .await
                .context("Create harness thread")?;
            native_id = Some(id.clone());

            // Subscribe before recording the session and before allowing a prompt.
            let stream = harness
                .events(&id)
                .await
                .context("Subscribe to harness events")?;
            let session = self
                .database
                .create_session(NewSession {
                    workspace_id: workspace.id,
                    first_thread: NewThread {
                        harness_type,
                        harness_thread_id: id.clone(),
                    },
                })
                .await
                .context("Persist session")?;

            let thread = session
                .threads()
                .await?
                .into_iter()
                .next()
                .context("Session has no initial thread")?;
            self.activate_thread(harness.as_ref(), session.id(), thread, stream)
                .await?;

            Ok::<_, anyhow::Error>(session)
        }
        .await;

        let session = match setup {
            Ok(created) => created,
            Err(error) => {
                return Err(cleanup_setup(
                    error,
                    harness.as_ref(),
                    workspaces,
                    &workspace_id,
                    native_id.as_deref(),
                )
                .await);
            }
        };

        Ok(session.id().to_owned())
    }

    /// Add a harness thread to an existing session, sharing its workspace.
    /// Returns the database thread ID; sending a prompt is a separate operation.
    pub async fn start_thread(
        &self,
        session_id: &str,
        harness_type: HarnessType,
        options: ThreadOptions,
    ) -> Result<ThreadId> {
        let session = self
            .database
            .session(session_id)
            .await?
            .context("Session not found")?;
        let workspace = session.workspace().await?.context("Workspace not found")?;
        ensure!(
            workspace
                .record()
                .await?
                .context("Workspace not found")?
                .state
                == WorkspaceState::Live,
            "Workspace is not live"
        );
        let mut active = false;
        for thread in session.threads().await? {
            if thread.record().await?.context("Thread not found")?.status == ThreadStatus::Active {
                active = true;
                break;
            }
        }
        ensure!(active, "Session has no active threads");

        let harness = self
            .harness_managers
            .get(&harness_type)
            .context("Unknown harness type")?;
        let native_id = harness
            .start_thread(options)
            .await
            .context("Create harness thread")?;
        let setup = async {
            let stream = harness
                .events(&native_id)
                .await
                .context("Subscribe to harness events")?;
            let thread = session
                .add_thread(NewThread {
                    harness_type,
                    harness_thread_id: native_id.clone(),
                })
                .await
                .context("Persist thread")?;
            self.activate_thread(harness.as_ref(), session.id(), thread, stream)
                .await
        }
        .await;

        match setup {
            Ok(id) => Ok(id),
            Err(error) => {
                // The shared workspace and other threads belong to the existing session.
                match harness.stop_thread(&native_id).await {
                    Ok(()) => Err(error),
                    Err(cleanup) => {
                        Err(error.context(format!("Thread cleanup failed: {cleanup:#}")))
                    }
                }
            }
        }
    }

    async fn activate_thread(
        &self,
        harness: &dyn HarnessManager,
        session_id: &str,
        thread: Thread,
        stream: RawEventStream,
    ) -> Result<ThreadId> {
        let record = thread.record().await?.context("Thread not found")?;
        if let Err(error) = harness
            .bind_session(&record.harness_thread_id, session_id)
            .await
        {
            if let Err(mark) = thread.set_status(ThreadStatus::Failed).await {
                return Err(error.context(format!("Mark failed session binding: {mark:#}")));
            }
            return Err(error.context("Bind harness session identity"));
        }

        let id = thread.id().to_owned();
        self.collectors
            .lock()
            .await
            .insert(id.clone(), tokio::spawn(events::persist(thread, stream)));
        Ok(id)
    }

    pub async fn stop_session(&self, session_id: &str) -> Result<()> {
        let session = self
            .database
            .session(session_id)
            .await?
            .context("Session not found")?;
        let workspaces = &self.workspace_manager;
        let mut ingestion_error = None;

        for thread in session.threads().await? {
            let record = thread.record().await?.context("Thread not found")?;
            if record.status == ThreadStatus::Inactive {
                self.collectors.lock().await.remove(thread.id());
                continue;
            }

            let harness = self
                .harness_managers
                .get(&record.harness_type)
                .context("Unknown harness type")?;
            harness.stop_thread(&record.harness_thread_id).await?;

            let collector = self.collectors.lock().await.remove(thread.id());
            if let Some(mut collector) = collector {
                // Do not hold the registry lock while waiting for this thread to finish.
                match timeout(Duration::from_secs(10), &mut collector).await {
                    Ok(result) => {
                        if let Err(error) = result
                            .map_err(anyhow::Error::from)
                            .and_then(|result| result)
                        {
                            ingestion_error = Some(error);
                        }
                    }
                    Err(error) => {
                        collector.abort();
                        thread.set_status(ThreadStatus::Failed).await?;
                        ingestion_error = Some(
                            anyhow::Error::from(error).context("Timed out draining harness events"),
                        );
                    }
                }
            }

            if thread.record().await?.context("Thread not found")?.status != ThreadStatus::Failed {
                thread.set_status(ThreadStatus::Inactive).await?;
            }
        }

        let record = session.record().await?.context("Session not found")?;
        workspaces.close_workspace(&record.workspace_id).await?;

        // Retain the session, threads, and events as history. Workspace stop is idempotent.
        if let Some(error) = ingestion_error {
            return Err(error);
        }

        Ok(())
    }

    /// Uses the database thread ID, not OpenCode's native session ID.
    pub async fn send(&self, thread_id: &str, message: &str) -> Result<()> {
        let thread = self.thread(thread_id).await?;
        let record = thread.record().await?.context("Thread not found")?;
        ensure!(
            record.status == ThreadStatus::Active,
            "Thread is not active"
        );
        ensure!(
            self.collectors
                .lock()
                .await
                .get(thread_id)
                .is_some_and(|task| !task.is_finished()),
            "Thread has no running event collector"
        );
        self.harness_managers
            .get(&record.harness_type)
            .context("Unknown harness type")?
            .send(&record.harness_thread_id, message)
            .await
    }

    pub async fn listen(&self, thread_id: &str, after: EventCursor) -> Result<EventStream> {
        let thread = self.thread(thread_id).await?;
        let record = thread.record().await?.context("Thread not found")?;
        let harness = self
            .harness_managers
            .get(&record.harness_type)
            .context("Unknown harness type")?;
        Ok(events::listen(
            thread,
            after,
            harness.decoder(&record.harness_thread_id),
        ))
    }

    pub async fn run_subagent(
        &self,
        session_id: &str,
        parent_native_id: &str,
        request: SubAgent,
    ) -> Result<ToolOutput> {
        let SubAgent::Create {
            prompt,
            system_prompt,
            model,
            block_on_completion,
        } = request;
        ensure!(
            block_on_completion,
            "Background subagents are not supported"
        );
        let session = self
            .database
            .session(session_id)
            .await?
            .context("Session not found")?;
        let mut parent = None;
        for thread in session.threads().await? {
            let record = thread.record().await?.context("Thread not found")?;
            if record.harness_thread_id == parent_native_id {
                parent = Some(record);
                break;
            }
        }
        let parent = parent.context("Parent thread not found in session")?;
        ensure!(
            parent.status == ThreadStatus::Active,
            "Parent thread is not active"
        );

        let id = self
            .start_thread(
                session_id,
                parent.harness_type,
                ThreadOptions {
                    system_prompt,
                    model: Some(model),
                },
            )
            .await?;
        let thread = self.thread(&id).await?;
        let native_id = thread
            .record()
            .await?
            .context("Thread not found")?
            .harness_thread_id;
        let mut events = self.listen(&id, 0).await?;
        let harness = self
            .harness_managers
            .get(&parent.harness_type)
            .context("Unknown harness type")?;
        harness.send(&native_id, &prompt).await?;

        // Consume committed events, retaining snapshots/deltas for the final answer.
        let mut parts: Vec<(String, String, String)> = Vec::new();
        while let Some(batch) = events.recv().await {
            for event in batch?.events {
                match event {
                    Event::ContentUpdated {
                        message_id,
                        part_id,
                        kind: ContentKind::Text,
                        update,
                    } => {
                        let index = parts
                            .iter()
                            .position(|(m, p, _)| *m == message_id && *p == part_id);
                        let index = index.unwrap_or_else(|| {
                            parts.push((message_id, part_id, String::new()));
                            parts.len() - 1
                        });
                        match update {
                            TextUpdate::Snapshot(text) => parts[index].2 = text,
                            TextUpdate::Delta(text) => parts[index].2.push_str(&text),
                        }
                    }
                    Event::TurnFinished {
                        outcome: TurnOutcome::Completed,
                        ..
                    } => {
                        let answer = parts
                            .last()
                            .map(|(_, _, text)| text.as_str())
                            .unwrap_or_default();
                        return Ok(ToolOutput {
                            output: format!(
                                "task_id: {id}\n\n<task_result>\n{answer}\n</task_result>"
                            ),
                            exit_code: None,
                        });
                    }
                    Event::TurnFinished { outcome, .. } => {
                        anyhow::bail!("Subagent {id} failed: {outcome:?}")
                    }
                    _ => {}
                }
            }
        }
        anyhow::bail!("Subagent {id} event stream ended before completion")
    }

    async fn thread(&self, id: &str) -> Result<Thread> {
        self.database.thread(id).await?.context("Thread not found")
    }
}

impl<W: WorkspaceManager> Drop for SessionManager<W> {
    fn drop(&mut self) {
        for collector in self.collectors.get_mut().values() {
            collector.abort();
        }
    }
}

/// Attempt every applicable cleanup, keeping the setup error as the source.
async fn cleanup_setup<W: WorkspaceManager>(
    error: anyhow::Error,
    harness: &dyn HarnessManager,
    workspaces: &W,
    workspace_id: &str,
    native_id: Option<&str>,
) -> anyhow::Error {
    let mut failures = Vec::new();
    if let Some(id) = native_id {
        if let Err(cleanup) = harness.stop_thread(id).await {
            failures.push(format!("thread cleanup failed: {cleanup:#}"));
        }
    }
    if let Err(cleanup) = workspaces.close_workspace(workspace_id).await {
        failures.push(format!("workspace cleanup failed: {cleanup:#}"));
    }

    if failures.is_empty() {
        error
    } else {
        error.context(format!("Setup cleanup: {}", failures.join("; ")))
    }
}
