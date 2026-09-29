//! [`SessionManager`]: session and thread lifecycle, message delivery, event listening,
//! and the in-memory registry of pending client tool calls.
use std::{fmt, sync::Arc};

use crate::{
    database::{
        Database, EventCursor, Session, SessionId, SessionRecord, Thread, ThreadId, ThreadRecord,
    },
    harness::{EventStream, HarnessManager, ThreadOptions},
    workspace::{WorkspaceData, WorkspaceManager},
};
use anyhow::{Context, Result, ensure};
use tokio::sync::oneshot;

use super::{
    SessionConfig,
    client_tools::{ClientToolResult, PendingClientTool, Waiters},
    events,
};

pub struct SessionManager<W: WorkspaceManager> {
    database: Database,
    harness: Box<dyn HarnessManager>,
    workspace_manager: W,
    client_tools: Waiters,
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
            client_tools: Waiters::default(),
        }
    }

    pub async fn start_session(
        &self,
        config: SessionConfig,
        data: WorkspaceData,
    ) -> Result<CreatedSession> {
        let workspaces = &self.workspace_manager;
        let workspace = workspaces.create_workspace(data).await?;
        let workspace_id = workspace.id.clone();

        let native_id = match self
            .harness
            .start_thread(ThreadOptions {
                system_prompt: config.system_prompt,
                model: config.model,
            })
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
                    consistency: config.consistency,
                    tools: config.tools,
                    first_thread: ThreadRecord {
                        parent_thread_id: None,
                        harness_type: config.harness,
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
            self.client_tools
                .lock()
                .unwrap()
                .retain(|(pending, _), _| pending != thread.id());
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

    /// Returns once the harness accepts the message; uses the database thread ID, not the native one.
    /// A message sent to a thread with a running turn joins that turn.
    pub async fn send(self: &Arc<Self>, thread_id: &str, message: &str) -> Result<(), SessionError>
    where
        W: 'static,
    {
        let thread = self.thread(thread_id).await?;
        let session = self.session(&thread.record().session_id).await?;
        if session.record().closed {
            return Err(SessionError::Closed);
        }

        // Delivery runs detached so a dropped request still delivers the message.
        let manager = self.clone();
        let message = message.to_owned();
        tokio::spawn(async move {
            manager
                .harness
                .send(&thread.record().harness_thread_id, &message)
                .await
        })
        .await
        .context("Deliver message")??;

        Ok(())
    }

    /// Registers a client tool call on a database thread. Register before announcing the call,
    /// so an immediate answer is not lost.
    ///
    /// # Errors
    ///
    /// Fails when the harness reuses a call ID that is still pending.
    pub fn expect_client_tool(&self, thread_id: &str, call_id: &str) -> Result<PendingClientTool> {
        let key = (thread_id.to_owned(), call_id.to_owned());
        let (sender, receiver) = oneshot::channel();
        let mut waiters = self.client_tools.lock().unwrap();
        ensure!(
            !waiters.contains_key(&key),
            "Client tool call {call_id} is already pending"
        );
        waiters.insert(key.clone(), sender);

        Ok(PendingClientTool {
            key,
            waiters: self.client_tools.clone(),
            receiver,
        })
    }

    /// Delivers a client's answer to a pending call on a database thread.
    ///
    /// # Errors
    ///
    /// [`SessionError::NotFound`] when the call is not pending: never requested, already
    /// answered, or released.
    pub fn submit_tool_result(
        &self,
        thread_id: &str,
        call_id: &str,
        result: ClientToolResult,
    ) -> Result<(), SessionError> {
        let sender = self
            .client_tools
            .lock()
            .unwrap()
            .remove(&(thread_id.to_owned(), call_id.to_owned()))
            .ok_or(SessionError::NotFound)?;

        sender.send(result).map_err(|_| SessionError::NotFound)
    }

    pub async fn listen(
        &self,
        thread_id: &str,
        after: EventCursor,
    ) -> Result<EventStream, SessionError> {
        let thread = self.thread(thread_id).await?;
        let session = self.session(&thread.record().session_id).await?;
        Ok(events::listen(thread, session, after))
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
