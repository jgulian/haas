//! The session-wide contract a client fixes at creation: harness, consistency, model,
//! system prompt and client tools. [`SessionConfig::parse`] is its only entry point.
use std::collections::HashSet;

use anyhow::bail;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::harness::{HarnessType, Model};

/// Session-wide execution contract, fixed when the session starts.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SessionConfig {
    pub harness: HarnessType,
    pub consistency: Consistency,
    pub model: Option<Model>,
    pub system_prompt: Option<String>,
    pub tools: Vec<ClientTool>,
}

/// Why a submitted config was refused: malformed, or recognized but not implemented.
#[derive(Debug)]
pub(super) enum SessionConfigError {
    Invalid(String),
    Unsupported(&'static str),
}

impl SessionConfig {
    /// Parses and validates a client-submitted JSON config.
    ///
    /// # Errors
    ///
    /// [`SessionConfigError::Invalid`] for malformed JSON, unknown fields, empty or duplicate
    /// tool names, or tool parameters that are not a JSON object;
    /// [`SessionConfigError::Unsupported`] for the `full` consistency model.
    pub(super) fn parse(text: &str) -> Result<Self, SessionConfigError> {
        let config: Self = serde_json::from_str(text).map_err(|error| {
            SessionConfigError::Invalid(format!("Invalid session config: {error}"))
        })?;
        if config.consistency == Consistency::Full {
            return Err(SessionConfigError::Unsupported(
                "Consistency model full is not supported",
            ));
        }

        let mut names = HashSet::new();
        for tool in &config.tools {
            if tool.name.trim().is_empty() {
                return Err(SessionConfigError::Invalid(
                    "Tool names cannot be empty".into(),
                ));
            }
            if !names.insert(tool.name.as_str()) {
                return Err(SessionConfigError::Invalid(format!(
                    "Duplicate tool name: {}",
                    tool.name
                )));
            }
            if serde_json::from_str::<Map<String, Value>>(&tool.parameters).is_err() {
                return Err(SessionConfigError::Invalid(format!(
                    "Tool {} parameters must be a JSON object schema",
                    tool.name
                )));
            }
        }

        Ok(config)
    }
}

/// How much workspace state is guaranteed durable as the session runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Consistency {
    #[default]
    Interactive,
    Full,
}

impl Consistency {
    pub(crate) fn as_sql(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Full => "full",
        }
    }

    pub(crate) fn from_sql(value: &str) -> anyhow::Result<Self> {
        match value {
            "interactive" => Ok(Self::Interactive),
            "full" => Ok(Self::Full),
            other => bail!("Invalid session consistency: {other}"),
        }
    }
}

/// A tool executed by the client rather than in the workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientTool {
    pub name: String,
    pub description: String,
    pub parameters: String,
}
