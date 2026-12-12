use serde::{Deserialize, Serialize};

use open_responses::Item;

/// One entry of an agent's history, which is stored and given to the API as
/// this JSON.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct HistoryEntry {
    /// The first checkpoint that held this entry, or none until one does.
    pub(crate) checkpoint: Option<i64>,
    /// Whether `checkpoint` is committed.
    pub(crate) committed: bool,
    /// What was said or done, in the Open Responses item format.
    pub(crate) item: Item,
}
