use std::collections::HashMap;

use crate::{
    database::{
        Database, EventCursor, SessionId, SessionRecord, Thread, ThreadId, ThreadRecord,
    },
    harness::{EventStream, HarnessManager, HarnessType, ThreadOptions},
    workspace::{WorkspaceHint, WorkspaceManager},
};
use anyhow::{Context, Result, ensure};

use super::events;

pub struct SessionManager<W: WorkspaceManager> {
    database: Database,
    harness_managers: HashMap<HarnessType, Box<dyn HarnessManager>>,
    workspace_manager: W,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedSession {
    pub session_id: SessionId,
    pub initial_thread_id: ThreadId,
}

impl<W: WorkspaceManager + 'static> SessionManager<W> {
    pub fn new(
        database: Database,
        harness_managers: HashMap<HarnessType, Box<dyn HarnessManager>>,
        workspace_manager: W,
    ) -> Self {
        Self {
            database,
            harness_managers,
            workspace_manager,
        }
    }

    pub async fn start_session(
        &self,
        harness_type: HarnessType,
        data: W::Data,
    ) -> Result<CreatedSession> {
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

            let session = self
                .database
                .create_session(SessionRecord {
                    workspace_id: workspace.id,
                    first_thread: ThreadRecord {
                        parent_thread_id: None,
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
            let initial_thread_id = self
                .activate_thread(harness.as_ref(), session.id(), thread)
                .await?;

            Ok::<_, anyhow::Error>((session, initial_thread_id))
        }
        .await;

        let (session, initial_thread_id) = match setup {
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

        Ok(CreatedSession {
            session_id: session.id().to_owned(),
            initial_thread_id,
        })
    }

    /// Create a child thread in the same open session and live workspace.
    /// Returns the database thread ID; sending a prompt is a separate operation.
    pub async fn create_child_thread(
        &self,
        parent_thread_id: &str,
        options: ThreadOptions,
    ) -> Result<ThreadId> {
        let parent = self.thread(parent_thread_id).await?;
        let parent_record = parent.record().await?.context("Parent thread not found")?;
        let session = self
            .database
            .session(&parent_record.session_id)
            .await?
            .context("Session not found")?;
        ensure!(
            !session.record().await?.context("Session not found")?.closed,
            "Session is closed"
        );
        let harness = self
            .harness_managers
            .get(&parent_record.harness_type)
            .context("Unknown harness type")?;
        let native_id = harness
            .start_thread(options)
            .await
            .context("Create harness thread")?;
        let setup = async {
            let thread = session
                .add_thread(ThreadRecord {
                    parent_thread_id: Some(parent_thread_id.to_owned()),
                    harness_type: parent_record.harness_type,
                    harness_thread_id: native_id.clone(),
                })
                .await
                .context("Persist thread")?;
            self.activate_thread(harness.as_ref(), session.id(), thread)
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
    ) -> Result<ThreadId> {
        let record = thread.record().await?.context("Thread not found")?;
        harness
            .bind_session(&record.harness_thread_id, session_id)
            .await
            .context("Bind harness session identity")?;

        Ok(thread.id().to_owned())
    }

    pub async fn stop_session(&self, session_id: &str) -> Result<()> {
        let session = self
            .database
            .session(session_id)
            .await?
            .context("Session not found")?;
        if session.record().await?.context("Session not found")?.closed {
            return Ok(());
        }
        let workspaces = &self.workspace_manager;
        let mut failures = Vec::new();

        for thread in session.threads().await? {
            let record = thread.record().await?.context("Thread not found")?;

            let harness = self
                .harness_managers
                .get(&record.harness_type)
                .context("Unknown harness type")?;
            if let Err(error) = harness.stop_thread(&record.harness_thread_id).await {
                failures.push(format!("Stop thread {}: {error:#}", thread.id()));
            }
        }

        let record = session.record().await?.context("Session not found")?;
        if let Err(error) = workspaces.close_workspace(&record.workspace_id).await {
            failures.push(format!("Close workspace: {error:#}"));
        }

        if !failures.is_empty() {
            anyhow::bail!(failures.join("; "));
        }

        session.close().await?;

        Ok(())
    }

    /// Uses the database thread ID, not OpenCode's native session ID.
    pub async fn send(&self, thread_id: &str, message: &str) -> Result<()> {
        let thread = self.thread(thread_id).await?;
        let record = thread.record().await?.context("Thread not found")?;
        ensure!(
            !self
                .database
                .session(&record.session_id)
                .await?
                .context("Session not found")?
                .record()
                .await?
                .context("Session not found")?
                .closed,
            "Session is closed"
        );
        let session = self
            .database
            .session(&record.session_id)
            .await?
            .context("Session not found")?;
        let workspace = session.workspace().await?.context("Workspace not found")?;
        if let Err(error) = self
            .workspace_manager
            .hint(workspace.id(), WorkspaceHint::TurnStarted)
            .await
        {
            return Err(error.context("Prepare workspace for turn"));
        }

        let result = self
            .harness_managers
            .get(&record.harness_type)
            .context("Unknown harness type")?
            .send(&record.harness_thread_id, message)
            .await;
        if let Err(error) = result {
            return match self
                .workspace_manager
                .hint(workspace.id(), WorkspaceHint::TurnFinished)
                .await
            {
                Ok(()) => Err(error),
                Err(cleanup) => {
                    Err(error.context(format!("Release workspace after failed send: {cleanup:#}")))
                }
            };
        }

        Ok(())
    }

    pub async fn listen(&self, thread_id: &str, after: EventCursor) -> Result<EventStream> {
        let thread = self.thread(thread_id).await?;
        let record = thread.record().await?.context("Thread not found")?;
        let harness = self
            .harness_managers
            .get(&record.harness_type)
            .context("Unknown harness type")?;
        let session = self
            .database
            .session(&record.session_id)
            .await?
            .context("Session not found")?;
        Ok(events::listen(
            thread,
            session,
            after,
            harness.decoder(&record.harness_thread_id),
        ))
    }

    async fn thread(&self, id: &str) -> Result<Thread> {
        self.database.thread(id).await?.context("Thread not found")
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
    if let Some(id) = native_id
        && let Err(cleanup) = harness.stop_thread(id).await
    {
        failures.push(format!("thread cleanup failed: {cleanup:#}"));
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
