use anyhow::{Context, Result};

use crate::{
    harness::WorkspaceCall,
    tools::{WorkspaceOperation, WorkspaceOperationAnalysis},
    workspace::{CheckpointKind, CheckpointSlot},
};

use super::{records::*, sqlite::SqliteStore};

/// Shared backend with inexpensive, independently usable entity handles.
#[derive(Clone)]
pub struct Database {
    store: SqliteStore,
}

impl Database {
    pub async fn create_workspace(&self, record: WorkspaceRecord) -> Result<Workspace> {
        self.store.create_workspace(record.clone()).await?;
        Ok(Workspace {
            database: self.clone(),
            record,
        })
    }

    pub fn new(store: SqliteStore) -> Self {
        Self { store }
    }

    pub async fn create_session(&self, session: SessionRecord) -> Result<Session> {
        let record = self.store.create_session(session).await?;

        Ok(Session {
            database: self.clone(),
            record,
        })
    }

    pub async fn session(&self, id: &str) -> Result<Option<Session>> {
        Ok(self.store.get_session(id).await?.map(|record| Session {
            database: self.clone(),
            record,
        }))
    }

    pub async fn thread(&self, id: &str) -> Result<Option<Thread>> {
        Ok(self.store.get_thread(id).await?.map(|record| Thread {
            database: self.clone(),
            record,
        }))
    }

    pub async fn workspace(&self, id: &str) -> Result<Option<Workspace>> {
        Ok(self.store.get_workspace(id).await?.map(|record| Workspace {
            database: self.clone(),
            record,
        }))
    }

    pub(crate) async fn workspace_call(
        &self,
        workspace_id: &str,
        invocation_id: &str,
    ) -> Result<Option<WorkspaceCall>> {
        self.store.workspace_call(workspace_id, invocation_id).await
    }
}

#[derive(Clone)]
pub struct Session {
    database: Database,
    record: StoredSessionRecord,
}

impl Session {
    pub fn id(&self) -> &str {
        &self.record.id
    }

    /// The record as of the last load; other handles may have closed the session since.
    pub fn record(&self) -> &StoredSessionRecord {
        &self.record
    }

    /// Reload the record to observe changes made through other handles.
    pub async fn refresh(&mut self) -> Result<()> {
        self.record = self
            .database
            .store
            .get_session(&self.record.id)
            .await?
            .context("Session not found")?;
        Ok(())
    }

    pub async fn close(&mut self) -> Result<()> {
        self.database.store.close_session(&self.record.id).await?;
        self.record.closed = true;
        Ok(())
    }

    pub async fn add_thread(&self, thread: ThreadRecord) -> Result<Thread> {
        let record = self
            .database
            .store
            .add_thread(&self.record.id, thread)
            .await?;

        Ok(Thread {
            database: self.database.clone(),
            record,
        })
    }

    pub async fn threads(&self) -> Result<Vec<Thread>> {
        let records = self.database.store.list_threads(&self.record.id).await?;

        Ok(records
            .into_iter()
            .map(|record| Thread {
                database: self.database.clone(),
                record,
            })
            .collect())
    }
}

#[derive(Clone)]
pub struct Thread {
    database: Database,
    record: StoredThreadRecord,
}

impl Thread {
    pub fn id(&self) -> &str {
        &self.record.id
    }

    pub fn record(&self) -> &StoredThreadRecord {
        &self.record
    }

    pub async fn append_events(&self, events: Vec<NewEvent>) -> Result<Vec<EventRecord>> {
        self.database
            .store
            .append_events(&self.record.id, events)
            .await
    }

    pub async fn events(&self, after: EventCursor, limit: usize) -> Result<Vec<EventRecord>> {
        self.database
            .store
            .read_events(&self.record.id, after, limit)
            .await
    }
}

#[derive(Clone)]
pub struct Workspace {
    database: Database,
    record: WorkspaceRecord,
}

impl Workspace {
    pub async fn append_tool_call(
        &self,
        call: WorkspaceOperation,
        analysis: WorkspaceOperationAnalysis,
        invocation_id: String,
    ) -> Result<WorkspaceToolCall> {
        self.database
            .store
            .append_tool_call(&self.record.id, call, analysis, invocation_id)
            .await
    }

    pub async fn checkpoint(&self) -> Result<Option<WorkspaceCheckpoint>> {
        self.database
            .store
            .get_workspace_checkpoint(&self.record.id)
            .await
    }

    /// Commit `slot` as the current checkpoint, durable through the call before `buffered_from`.
    pub async fn commit_checkpoint(
        &mut self,
        slot: CheckpointSlot,
        kind: CheckpointKind,
        generation: u64,
        buffered_from: Option<u64>,
    ) -> Result<WorkspaceCheckpoint> {
        let checkpoint = self
            .database
            .store
            .commit_workspace_checkpoint(&self.record.id, slot, kind, generation, buffered_from)
            .await?;
        self.record.state = match kind {
            CheckpointKind::Persist => WorkspaceState::Live,
            CheckpointKind::Hibernate => WorkspaceState::Swapped,
        };
        Ok(checkpoint)
    }

    pub async fn accept_tool_call(&self, number: u64) -> Result<()> {
        self.database
            .store
            .accept_tool_call(&self.record.id, number)
            .await
    }

    /// Accepted calls a restore must replay: those above the committed checkpoint's `through`.
    pub async fn pending_tool_calls(&self) -> Result<Vec<WorkspaceToolCall>> {
        self.database
            .store
            .pending_tool_calls(&self.record.id)
            .await
    }

    pub fn id(&self) -> &str {
        &self.record.id
    }

    pub fn record(&self) -> &WorkspaceRecord {
        &self.record
    }

    pub async fn set_state(&mut self, state: WorkspaceState) -> Result<()> {
        self.database
            .store
            .set_workspace_state(&self.record.id, state.clone())
            .await?;
        self.record.state = state;
        Ok(())
    }
}
