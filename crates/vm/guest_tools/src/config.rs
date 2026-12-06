use rmpv::Value;
use serde::{Deserialize, Serialize};

use crate::state::State;

/// Configuration for [`crate::GuestTools`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuestToolsConfig;

impl From<GuestToolsConfig> for Value {
    fn from(_config: GuestToolsConfig) -> Value {
        State::default().save()
    }
}

impl From<Value> for GuestToolsConfig {
    fn from(value: Value) -> GuestToolsConfig {
        let mut state = State::default();
        state.load(value);

        GuestToolsConfig
    }
}
