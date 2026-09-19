use std::sync::Arc;

use anyhow::Result;
use serde_json::Value;

use super::{records::*, store::DatabaseStore};

/// Shared backend with inexpensive, independently usable entity handles.
#[derive(Clone)]
pub struct Database {
    store: Arc<dyn DatabaseStore>,
}

impl Database {
    pub async fn create_workspace(&self, record: WorkspaceRecord) -> Result<Workspace> {
        let id = record.id.clone();
        self.store.create_workspace(record).await?;
        Ok(Workspace {
            database: self.clone(),
            id,
        })
    }

    pub fn new(store: Arc<dyn DatabaseStore>) -> Self {
        Self { store }
    }

    pub async fn create_session(&self, session: NewSession) -> Result<Session> {
        let record = self.store.create_session(session).await?;

        Ok(Session {
            database: self.clone(),
            id: record.id,
        })
    }

    pub async fn session(&self, id: &str) -> Result<Option<Session>> {
        Ok(self.store.get_session(id).await?.map(|record| Session {
            database: self.clone(),
            id: record.id,
        }))
    }

    pub async fn thread(&self, id: &str) -> Result<Option<Thread>> {
        Ok(self.store.get_thread(id).await?.map(|record| Thread {
            database: self.clone(),
            id: record.id,
        }))
    }

    pub async fn workspace(&self, id: &str) -> Result<Option<Workspace>> {
        Ok(self.store.get_workspace(id).await?.map(|record| Workspace {
            database: self.clone(),
            id: record.id,
        }))
    }
}

#[derive(Clone)]
pub struct Session {
    database: Database,
    id: SessionId,
}

impl Session {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub async fn record(&self) -> Result<Option<SessionRecord>> {
        self.database.store.get_session(&self.id).await
    }

    pub async fn add_thread(&self, thread: NewThread) -> Result<Thread> {
        let record = self.database.store.add_thread(&self.id, thread).await?;

        Ok(Thread {
            database: self.database.clone(),
            id: record.id,
        })
    }

    pub async fn threads(&self) -> Result<Vec<Thread>> {
        let records = self.database.store.list_threads(&self.id).await?;

        Ok(records
            .into_iter()
            .map(|record| Thread {
                database: self.database.clone(),
                id: record.id,
            })
            .collect())
    }

    pub async fn workspace(&self) -> Result<Option<Workspace>> {
        let Some(record) = self.record().await? else {
            return Ok(None);
        };

        self.database.workspace(&record.workspace_id).await
    }
}

#[derive(Clone)]
pub struct Thread {
    database: Database,
    id: ThreadId,
}

impl Thread {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub async fn record(&self) -> Result<Option<ThreadRecord>> {
        self.database.store.get_thread(&self.id).await
    }

    pub async fn set_status(&self, status: ThreadStatus) -> Result<()> {
        self.database
            .store
            .set_thread_status(&self.id, status)
            .await
    }

    pub async fn append_events(&self, events: Vec<Value>) -> Result<Vec<EventRecord>> {
        self.database.store.append_events(&self.id, events).await
    }

    pub async fn events(&self, after: EventCursor, limit: usize) -> Result<Vec<EventRecord>> {
        self.database
            .store
            .read_events(&self.id, after, limit)
            .await
    }
}

#[derive(Clone)]
pub struct Workspace {
    database: Database,
    id: WorkspaceId,
}

impl Workspace {
    pub async fn append_tool_call(
        &self,
        call: crate::tools::ToolCall,
    ) -> Result<WorkspaceToolCall> {
        self.database.store.append_tool_call(&self.id, call).await
    }

    pub async fn tool_calls(&self, after: u64, limit: usize) -> Result<Vec<WorkspaceToolCall>> {
        self.database
            .store
            .read_tool_calls(&self.id, after, limit)
            .await
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub async fn record(&self) -> Result<Option<WorkspaceRecord>> {
        self.database.store.get_workspace(&self.id).await
    }

    pub async fn set_state(&self, state: WorkspaceState) -> Result<()> {
        self.database
            .store
            .set_workspace_state(&self.id, state)
            .await
    }

    pub async fn buffer_tool_call(&self, call: ToolCall) -> Result<BufferedToolCall> {
        self.database.store.buffer_tool_call(&self.id, call).await
    }

    pub async fn buffered_tool_calls(
        &self,
        after: WriteCursor,
        limit: usize,
    ) -> Result<Vec<BufferedToolCall>> {
        self.database
            .store
            .read_buffered_tool_calls(&self.id, after, limit)
            .await
    }
}
