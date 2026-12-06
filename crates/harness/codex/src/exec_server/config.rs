use rmpv::Value;
use serde::{Deserialize, Serialize};

/// Configuration for [`super::ExecServer`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecServerConfig;

impl From<ExecServerConfig> for Value {
    fn from(_config: ExecServerConfig) -> Value {
        Value::Nil
    }
}

impl From<Value> for ExecServerConfig {
    fn from(value: Value) -> ExecServerConfig {
        assert_eq!(value, Value::Nil, "An ExecServer state is nil");

        ExecServerConfig
    }
}
