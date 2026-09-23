use std::fmt;

use crate::{
    database::{
        Database, EventCursor, Session, SessionId, SessionRecord, Thread, ThreadId, ThreadRecord,
    },
    harness::{EventStream, HarnessManager, HarnessType, ThreadOptions},
    workspace::{WorkspaceData, WorkspaceHint, WorkspaceManager},
};
use anyhow::{Context, Result, ensure};

use super::events;

pub struct SessionManager<W: WorkspaceManager> {
    database: Database,
    harness: Box<dyn HarnessManager>,
    workspace_manager: W,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedSession {
    pub session_id: SessionId,
    pub initial_thread_id: ThreadId,
}

/// Boundary error for session/thread lookups, distinct from opaque internal failures.
#[derive(Debug)]
pub enum SessionError {
    NotFound,
    Closed,
    Other(anyhow::Error),
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SessionError::NotFound => write!(f, "Not found"),
            SessionError::Closed => write!(f, "Session is closed"),
            SessionError::Other(error) => write!(f, "{error:#}"),
        }
    }
}

impl std::error::Error for SessionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SessionError::Other(error) => error.source(),
            SessionError::NotFound | SessionError::Closed => None,
        }
    }
}

impl From<anyhow::Error> for SessionError {
    fn from(error: anyhow::Error) -> Self {
        SessionError::Other(error)
    }
}

impl<W: WorkspaceManager + 'static> SessionManager<W> {
    pub fn new(database: Database, harness: Box<dyn HarnessManager>, workspace_manager: W) -> Self {
        Self {
            database,
            harness,
            workspace_manager,
        }
    }

    pub async fn start_session(
        &self,
        harness_type: HarnessType,
        data: WorkspaceData,
    ) -> Result<CreatedSession> {
        let workspaces = &self.workspace_manager;
        let workspace = workspaces.create_workspace(data).await?;
        let workspace_id = workspace.id.clone();

        let native_id = match self
            .harness
            .start_thread(Default::default())
            .await
            .context("Create harness thread")
        {
            Ok(id) => id,
            Err(error) => {
                return Err(cleanup_setup(
                    error,
                    self.harness.as_ref(),
                    workspaces,
                    &workspace_id,
                    None,
                )
                .await);
            }
        };
        let setup = async {
            let session = self
                .database
                .create_session(SessionRecord {
                    workspace_id: workspace.id,
                    first_thread: ThreadRecord {
                        parent_thread_id: None,
                        harness_type,
                        harness_thread_id: native_id.clone(),
                    },
                })
                .await
                .context("Persist session")?;

            let thread = session.threads().await?.remove(0);
            let initial_thread_id = self.activate_thread(session.id(), thread).await?;

            Ok::<_, anyhow::Error>((session, initial_thread_id))
        }
        .await;

        let (session, initial_thread_id) = match setup {
            Ok(created) => created,
            Err(error) => {
                return Err(cleanup_setup(
                    error,
                    self.harness.as_ref(),
                    workspaces,
                    &workspace_id,
                    Some(&native_id),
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
        let parent_record = parent.record();
        let session = self.session(&parent_record.session_id).await?;
        ensure!(!session.record().closed, "Session is closed");
        let native_id = self
            .harness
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
            self.activate_thread(session.id(), thread).await
        }
        .await;

        match setup {
            Ok(id) => Ok(id),
            Err(error) => {
                // The shared workspace and other threads belong to the existing session.
                match self.harness.stop_thread(&native_id).await {
                    Ok(()) => Err(error),
                    Err(cleanup) => {
                        Err(error.context(format!("Thread cleanup failed: {cleanup:#}")))
                    }
                }
            }
        }
    }

    async fn activate_thread(&self, session_id: &str, thread: Thread) -> Result<ThreadId> {
        self.harness
            .bind_session(&thread.record().harness_thread_id, session_id)
            .await
            .context("Bind harness session identity")?;

        Ok(thread.id().to_owned())
    }

    pub async fn stop_session(&self, session_id: &str) -> Result<(), SessionError> {
        let mut session = self.session(session_id).await?;
        if session.record().closed {
            return Ok(());
        }
        let workspaces = &self.workspace_manager;
        let mut failures = Vec::new();

        for thread in session.threads().await? {
            let record = thread.record();
            if let Err(error) = self.harness.stop_thread(&record.harness_thread_id).await {
                failures.push(format!("Stop thread {}: {error:#}", thread.id()));
            }
        }

        if let Err(error) = workspaces
            .close_workspace(&session.record().workspace_id)
            .await
        {
            failures.push(format!("Close workspace: {error:#}"));
        }

        if !failures.is_empty() {
            return Err(anyhow::anyhow!(failures.join("; ")).into());
        }

        session.close().await?;

        Ok(())
    }

    /// Uses the database thread ID, not OpenCode's native session ID.
    pub async fn send(&self, thread_id: &str, message: &str) -> Result<(), SessionError> {
        let thread = self.thread(thread_id).await?;
        let record = thread.record();
        let session = self.session(&record.session_id).await?;
        let session_record = session.record();
        if session_record.closed {
            return Err(SessionError::Closed);
        }
        if let Err(error) = self
            .workspace_manager
            .hint(&session_record.workspace_id, WorkspaceHint::TurnStarted)
            .await
        {
            return Err(error.context("Prepare workspace for turn").into());
        }

        let result = self.harness.send(&record.harness_thread_id, message).await;
        if let Err(error) = result {
            return match self
                .workspace_manager
                .hint(&session_record.workspace_id, WorkspaceHint::TurnFinished)
                .await
            {
                Ok(()) => Err(error.into()),
                Err(cleanup) => Err(error
                    .context(format!("Release workspace after failed send: {cleanup:#}"))
                    .into()),
            };
        }

        Ok(())
    }

    pub async fn listen(
        &self,
        thread_id: &str,
        after: EventCursor,
    ) -> Result<EventStream, SessionError> {
        let thread = self.thread(thread_id).await?;
        let record = thread.record();
        let session = self.session(&record.session_id).await?;
        let decoder = self.harness.decoder(&record.harness_thread_id);
        Ok(events::listen(thread, session, after, decoder))
    }

    async fn thread(&self, id: &str) -> Result<Thread, SessionError> {
        self.database
            .thread(id)
            .await?
            .ok_or(SessionError::NotFound)
    }

    async fn session(&self, id: &str) -> Result<Session, SessionError> {
        self.database
            .session(id)
            .await?
            .ok_or(SessionError::NotFound)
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
