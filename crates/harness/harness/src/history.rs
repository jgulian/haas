use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use crate::database::{self, HistoryEntry};
use open_responses::Item;

/// How much of an agent's history is in the database. It's saved with the
/// agent, so an agent restored from a checkpoint goes on from the history that
/// checkpoint held.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct History {
    /// The history's last entry in the database, or `None` before the first.
    end: Option<i64>,
    /// How many entries the history has in the database.
    length: usize,
}

impl History {
    /// Adds the items of `history`, all of the agent's, oldest first, that
    /// aren't in the database yet to `session`'s history there, not committed.
    pub async fn add(&mut self, pool: &PgPool, session: i64, history: Vec<Item>) {
        let added: Vec<HistoryEntry> = history
            .into_iter()
            .skip(self.length)
            .map(|item| HistoryEntry {
                checkpoint: None,
                committed: false,
                item,
            })
            .collect();
        if added.is_empty() {
            return;
        }

        self.end = database::add_history_entries(pool, session, self.end, &added).await;
        self.length += added.len();
    }

    /// Makes this `session`'s history, committed by `checkpoint`, which holds
    /// it.
    pub async fn commit(&self, pool: &PgPool, session: i64, checkpoint: i64) {
        database::commit_history_entries(pool, session, checkpoint, self.end).await;
    }
}
