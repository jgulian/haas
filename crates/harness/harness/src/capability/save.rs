use rmpv::Value;
use serde::{Deserialize, Serialize};

use super::config::HarnessConfiguration;
use super::turn_state::TurnState;

/// What a [`super::HarnessCapability`] keeps across a checkpoint.
#[derive(Serialize, Deserialize)]
pub(super) struct HarnessSave {
    /// What the capability was configured with.
    pub(super) configuration: HarnessConfiguration,
    /// Where the agent's turns are.
    pub(super) turn: TurnState,
    /// The last entry of the agent's history in the database, or `None` before
    /// the first.
    pub(super) history_end: Option<i64>,
}

impl From<HarnessSave> for Value {
    fn from(save: HarnessSave) -> Value {
        rmpv::ext::to_value(save).expect("A HarnessSave serializes to msgpack")
    }
}

impl From<Value> for HarnessSave {
    fn from(value: Value) -> HarnessSave {
        rmpv::ext::from_value(value).expect("A harness capability's state is a HarnessSave")
    }
}
