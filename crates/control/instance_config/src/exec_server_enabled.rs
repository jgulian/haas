//! How [`crate::CapabilitiesConfig::codex_exec_server`] is serialized: as
//! whether the exec server is there. An [`ExecServerConfig`] has no fields, so
//! serde writes it as nothing, the same as writing no exec server at all, and a
//! stored exec server would read back as none.

use serde::{Deserialize, Deserializer, Serializer};

use codex::exec_server::ExecServerConfig;

/// Writes whether `exec_server` is there.
pub(crate) fn serialize<S: Serializer>(
    exec_server: &Option<ExecServerConfig>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_bool(exec_server.is_some())
}

/// Reads an exec server back from whether one was there.
pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ExecServerConfig>, D::Error> {
    let enabled = bool::deserialize(deserializer)?;

    Ok(enabled.then_some(ExecServerConfig))
}

#[cfg(test)]
mod tests;
