//! What the database announces after each commit, so a unit waits for the change it needs
//! instead of re-reading the tables. Triggers in `schema.sql` notify the `changes` channel with
//! the key of each row a commit changed; each [`Database`](super::Database) reads them on one
//! listening connection and passes them to every [`Subscription`]. Start at
//! [`Database::subscribe`](super::Database::subscribe).

#[cfg(test)]
mod tests;

use std::time::Instant;

use anyhow::{Result, bail};
use sqlx::{PgPool, postgres::PgListener};
use tokio::{
    sync::broadcast::{self, Receiver, error::RecvError},
    task::JoinHandle,
    time::timeout_at,
};

use super::{ThreadId, WorkspaceId};

/// The channel the triggers notify.
const CHANNEL: &str = "changes";

/// How many notices a subscription may fall behind before it counts them as missed.
const CAPACITY: usize = 1024;

/// A change a commit made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    /// A row joined the thread's log, or the thread was created or its state or lease changed.
    Thread {
        workspace: WorkspaceId,
        thread: ThreadId,
    },
    /// The workspace was created, its state, checkpoint, responder, tunnel or lease changed, or
    /// a request joined its queue.
    Workspace(WorkspaceId),
}

impl Signal {
    /// Reads a trigger's payload.
    ///
    /// # Assumptions
    /// - `payload` is one the triggers in `schema.sql` wrote.
    fn from_payload(payload: &str) -> Self {
        let id = |word: Option<&str>| {
            word.and_then(|word| word.parse().ok())
                .expect("A change names its rows by their IDs")
        };
        let mut words = payload.split(' ');
        match words.next() {
            Some("thread") => Self::Thread {
                workspace: WorkspaceId(id(words.next())),
                thread: ThreadId(id(words.next())),
            },
            Some("workspace") => Self::Workspace(WorkspaceId(id(words.next()))),
            _ => unreachable!("The triggers announce only threads and workspaces"),
        }
    }
}

/// What the listener passes to its subscriptions.
#[derive(Clone, Copy, Debug)]
enum Notice {
    Changed(Signal),
    /// The listening connection dropped and was opened again; whatever was announced
    /// meanwhile is gone.
    Missed,
}

/// The listening connection, read on a task of its own for as long as this lives. If the
/// connection fails and can't be opened again, the task ends and every subscription with it.
pub(super) struct Listener {
    task: JoinHandle<()>,
    /// Never read: new subscriptions copy it to start from the latest notice.
    receiver: Receiver<Notice>,
}

impl Listener {
    /// Starts listening on a connection of its own from `pool`.
    ///
    /// # Errors
    /// - The connection or the `LISTEN` fails.
    pub(super) async fn start(pool: &PgPool) -> Result<Self> {
        let mut listener = PgListener::connect_with(pool).await?;
        listener.listen(CHANNEL).await?;
        let (sender, receiver) = broadcast::channel(CAPACITY);
        let task = tokio::spawn(async move {
            loop {
                let notice = match listener.try_recv().await {
                    Ok(Some(notification)) => {
                        Notice::Changed(Signal::from_payload(notification.payload()))
                    }
                    Ok(None) => Notice::Missed,
                    Err(error) => {
                        tracing::error!("Listening for database changes failed: {error:#}");
                        return;
                    }
                };
                // Nobody subscribed means nobody is waiting, so the notice can go unheard.
                let _ = sender.send(notice);
            }
        });

        Ok(Self { task, receiver })
    }

    /// A subscription to every change from now on.
    pub(super) fn subscribe(&self) -> Subscription {
        Subscription {
            receiver: self.receiver.resubscribe(),
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The changes since a task subscribed, which it takes in order as it waits for them. Take one
/// before reading what it waits on, so no commit falls between the read and the wait.
pub struct Subscription {
    receiver: Receiver<Notice>,
}

impl Subscription {
    /// Waits for the next change `concerns` accepts, for changes that may have been missed,
    /// which could be any, or for `deadline`, whichever comes first.
    ///
    /// # Errors
    /// - The listening connection failed and couldn't be opened again.
    pub async fn changed(
        &mut self,
        concerns: impl Fn(Signal) -> bool,
        deadline: Option<Instant>,
    ) -> Result<()> {
        let changed = async {
            loop {
                match self.receiver.recv().await {
                    Ok(Notice::Changed(signal)) if !concerns(signal) => {}
                    Ok(_) | Err(RecvError::Lagged(_)) => return Ok(()),
                    Err(RecvError::Closed) => bail!("The database stopped announcing changes"),
                }
            }
        };

        match deadline {
            Some(deadline) => timeout_at(deadline.into(), changed).await.unwrap_or(Ok(())),
            None => changed.await,
        }
    }
}
