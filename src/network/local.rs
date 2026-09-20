use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::{
    sync::{Mutex, mpsc},
    task::JoinHandle,
};

use super::{NetworkAttachment, NetworkManager, NetworkSession, NetworkSessionId};

const CHANNEL_CAPACITY: usize = 64;

pub struct LocalNetworkManager {
    state: Mutex<State>,
    sessions: mpsc::Sender<NetworkSession>,
}

#[derive(Default)]
struct State {
    next_id: u64,
    sessions: HashMap<NetworkSessionId, Session>,
}

struct Session {
    outbound: mpsc::Sender<Bytes>,
    inbound: Arc<Mutex<mpsc::Receiver<Bytes>>>,
    attachment: Option<Attachment>,
}

struct Attachment {
    inbound: mpsc::WeakSender<Bytes>,
    task: JoinHandle<()>,
}

impl Drop for Attachment {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl LocalNetworkManager {
    /// The relay consumes new sessions from the returned receiver.
    pub fn new() -> (Self, mpsc::Receiver<NetworkSession>) {
        let (sessions, receiver) = mpsc::channel(CHANNEL_CAPACITY);

        (
            Self {
                state: Mutex::new(State::default()),
                sessions,
            },
            receiver,
        )
    }
}

#[async_trait]
impl NetworkManager for LocalNetworkManager {
    async fn create(&self) -> Result<NetworkSessionId> {
        let mut state = self.state.lock().await;
        let next_id = state
            .next_id
            .checked_add(1)
            .context("Network session IDs exhausted")?;
        let id = NetworkSessionId(next_id);
        let (outbound, relay_outbound) = mpsc::channel(CHANNEL_CAPACITY);
        let (relay_inbound, inbound) = mpsc::channel(CHANNEL_CAPACITY);

        self.sessions
            .try_send(NetworkSession {
                id,
                outbound: relay_outbound,
                inbound: relay_inbound,
            })
            .context("Relay is unavailable or its session queue is full")?;
        state.next_id = next_id;
        state.sessions.insert(
            id,
            Session {
                outbound,
                inbound: Arc::new(Mutex::new(inbound)),
                attachment: None,
            },
        );

        Ok(id)
    }

    async fn attach(&self, id: NetworkSessionId) -> Result<NetworkAttachment> {
        let mut state = self.state.lock().await;
        let session = state
            .sessions
            .get_mut(&id)
            .context("Unknown network session")?;
        if let Some(active) = &session.attachment {
            ensure!(
                active
                    .inbound
                    .upgrade()
                    .is_none_or(|sender| sender.is_closed())
                    || active.task.is_finished(),
                "Network session already attached"
            );
        }

        // Abort the old pump before handing the persistent relay queues to a new one.
        session.attachment.take();
        let (outbound, mut from_worker) = mpsc::channel(CHANNEL_CAPACITY);
        let (to_worker, inbound) = mpsc::channel(CHANNEL_CAPACITY);
        let relay_outbound = session.outbound.clone();
        let relay_inbound = session.inbound.clone();
        let worker_inbound = to_worker.clone();
        let attachment_inbound = to_worker.downgrade();

        let task = tokio::spawn(async move {
            let upstream = async {
                while let Some(frame) = from_worker.recv().await {
                    if relay_outbound.send(frame).await.is_err() {
                        break;
                    }
                }
            };
            let downstream = async {
                let mut relay_inbound = relay_inbound.lock().await;
                while let Some(frame) = relay_inbound.recv().await {
                    if worker_inbound.send(frame).await.is_err() {
                        break;
                    }
                }
            };

            tokio::select! {
                _ = upstream => {},
                _ = downstream => {},
                _ = to_worker.closed() => {},
            }
        });
        session.attachment = Some(Attachment {
            inbound: attachment_inbound,
            task,
        });

        Ok(NetworkAttachment { outbound, inbound })
    }

    async fn close(&self, id: NetworkSessionId) -> Result<()> {
        let session = self.state.lock().await.sessions.remove(&id);
        if let Some(mut session) = session {
            if let Some(mut active) = session.attachment.take() {
                active.task.abort();
                let _ = (&mut active.task).await;
            }
        }

        Ok(())
    }
}
