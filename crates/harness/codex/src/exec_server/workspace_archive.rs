use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A gzipped tar archive that [`super::ExecServer`] unpacks into the
/// workspace. It's written as base64, so it's a string in JSON.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceArchive(pub Vec<u8>);

impl Serialize for WorkspaceArchive {
    /// Writes the archive as base64.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for WorkspaceArchive {
    /// Reads an archive written as base64, failing on a string that isn't
    /// base64.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<WorkspaceArchive, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        let archive = STANDARD.decode(encoded).map_err(D::Error::custom)?;

        Ok(WorkspaceArchive(archive))
    }
}
