//! Questions a harness hands to the client for the user, as specified in
//! `docs/autogen/design/client-interactions.md`. One shape covers OpenCode's `question` tool and
//! Codex's `request_user_input` and its async variant; each harness formats its own native output
//! from the answer. Approvals are out of scope under full autonomy.

use serde::{Deserialize, Serialize};

/// Ask the user one or more questions. With `blocking: false` (Codex's async tool) the harness
/// answers the model at once and the answer arrives later.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ask {
    pub questions: Vec<AskQuestion>,
    pub blocking: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AskQuestion {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    pub options: Vec<AskOption>,
    /// Whether several options may be chosen. Free text is always allowed.
    pub multiple: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AskOption {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// The user's reply: per question, in order, the chosen labels or typed text (possibly none),
/// or a dismissal, which only OpenCode has natively.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum AskAnswer {
    Answers { answers: Vec<Vec<String>> },
    Dismissed { dismissed: Dismissed },
}

/// Always `true` on the wire, so a dismissal reads `{"dismissed": true}`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dismissed;

impl Serialize for Dismissed {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bool(true)
    }
}

impl<'de> Deserialize<'de> for Dismissed {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match bool::deserialize(deserializer)? {
            true => Ok(Self),
            false => Err(serde::de::Error::custom("`dismissed` must be true")),
        }
    }
}
