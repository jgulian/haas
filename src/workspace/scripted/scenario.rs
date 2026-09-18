use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    time::Duration,
};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

/// Versioned fixture data. Loading never executes commands or reads environment variables.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub version: u32,
    pub platform: String,
    pub sequences: Vec<Sequence>,
    /// Explicit read-only disk fixture. Commands do not mutate these files.
    #[serde(default)]
    pub files: BTreeMap<String, Vec<u8>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sequence {
    pub name: String,
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub request: Request,
    pub result: Response,
}

/// Input bytes and timeout are part of the exact match, not ignored options.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Exec {
        command: String,
        #[serde(default)]
        stdin: Vec<u8>,
        #[serde(default)]
        timeout: Option<Duration>,
    },
    Upload {
        destination: String,
        content: Vec<u8>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Response {
    Output {
        #[serde(default)]
        stdout: String,
        #[serde(default)]
        stderr: String,
        exit_code: i32,
    },
    Uploaded,
    Error {
        message: String,
    },
}

impl Scenario {
    pub fn from_json(json: &str) -> Result<Self> {
        let scenario: Self = serde_json::from_str(json)?;
        scenario.validate()?;

        Ok(scenario)
    }

    pub async fn load(path: impl AsRef<Path>) -> Result<Self> {
        Self::from_json(&tokio::fs::read_to_string(path).await?)
    }

    pub fn to_json(&self) -> Result<String> {
        self.validate()?;

        Ok(serde_json::to_string_pretty(self)?)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.version == 1,
            "Unsupported scenario version: {}",
            self.version
        );
        ensure!(
            !self.platform.is_empty(),
            "Scenario platform cannot be empty"
        );
        let mut names = HashSet::new();

        for sequence in &self.sequences {
            ensure!(
                !sequence.name.is_empty() && names.insert(&sequence.name),
                "Sequence names must be nonempty and unique"
            );

            for step in &sequence.steps {
                ensure!(
                    matches!(
                        (&step.request, &step.result),
                        (_, Response::Error { .. })
                            | (Request::Exec { .. }, Response::Output { .. })
                            | (Request::Upload { .. }, Response::Uploaded)
                    ),
                    "Response type does not match request in sequence {}",
                    sequence.name
                );
            }
        }

        Ok(())
    }
}
