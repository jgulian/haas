//! In-process scripted VM. No shell, SSH connection, or guest filesystem is created.
mod checkpoint;
mod scenario;

pub use checkpoint::ScriptedOfflineDisk;

pub use scenario::{Request, Response, Scenario, Sequence, Step};

use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Result, bail, ensure};
use async_trait::async_trait;
use tokio::sync::Mutex;

use super::{
    qemu::{CommandOutput, ImageMetadata},
    vm::Vm,
};

pub struct ScriptedVm {
    scenario: Arc<Scenario>,
    positions: Mutex<Vec<usize>>,
}

impl ScriptedVm {
    pub fn new(scenario: Scenario) -> Result<Self> {
        scenario.validate()?;

        Ok(Self::from_shared(Arc::new(scenario)))
    }

    fn from_shared(scenario: Arc<Scenario>) -> Self {
        let positions = Mutex::new(vec![0; scenario.sequences.len()]);

        Self {
            scenario,
            positions,
        }
    }

    /// Explicit assertion: cleanup must remain possible even after a mismatch.
    pub async fn assert_finished(&self) -> Result<()> {
        let positions = self.positions.lock().await;
        let remaining: Vec<_> = self
            .scenario
            .sequences
            .iter()
            .zip(positions.iter())
            .filter(|(sequence, position)| **position != sequence.steps.len())
            .map(|(sequence, position)| {
                format!(
                    "{}: step {} of {}",
                    sequence.name,
                    position + 1,
                    sequence.steps.len()
                )
            })
            .collect();
        ensure!(
            remaining.is_empty(),
            "Unconsumed script steps: {}",
            remaining.join(", ")
        );

        Ok(())
    }

    pub async fn hibernate(self, checkpoint: &Path) -> Result<()> {
        <Self as Vm>::hibernate(self, checkpoint).await
    }

    async fn respond(&self, request: Request) -> Result<Response> {
        // One lock makes matching and advancing atomic for concurrent callers.
        // Independent sequences may interleave, but each preserves its own ordering.
        let mut positions = self.positions.lock().await;
        let matches: Vec<_> = self
            .scenario
            .sequences
            .iter()
            .enumerate()
            .filter(|(index, sequence)| {
                sequence
                    .steps
                    .get(positions[*index])
                    .is_some_and(|step| step.request == request)
            })
            .map(|(index, _)| index)
            .collect();
        ensure!(
            matches.len() <= 1,
            "Ambiguous scripted request: multiple sequences match"
        );
        let Some(&index) = matches.first() else {
            let expected: Vec<_> = self
                .scenario
                .sequences
                .iter()
                .zip(positions.iter())
                .filter(|(sequence, position)| **position < sequence.steps.len())
                .map(|(sequence, position)| format!("{} step {}", sequence.name, position + 1))
                .collect();
            bail!(
                "Unexpected scripted request; pending: {}. Compare command, stdin, timeout, or upload content against the fixture",
                expected.join(", ")
            );
        };
        let response = self.scenario.sequences[index].steps[positions[index]]
            .result
            .clone();
        positions[index] += 1;

        // An intentional error is a consumed interaction; a mismatch is not.
        match response {
            Response::Error { message } => bail!("Scripted VM error: {message}"),
            response => Ok(response),
        }
    }
}

#[async_trait]
impl Vm for ScriptedVm {
    type Config = Scenario;
    type OfflineDisk = ScriptedOfflineDisk;

    async fn persist(&self, checkpoint: &Path) -> Result<()> {
        self.save(checkpoint).await
    }

    async fn hibernate(self, checkpoint: &Path) -> Result<()> {
        self.save(checkpoint).await
    }

    async fn restore(checkpoint: &Path, work_dir: &Path) -> Result<Self> {
        Self::load(checkpoint, work_dir).await
    }

    async fn open_offline_disk(checkpoint: &Path) -> Result<Self::OfflineDisk> {
        ScriptedOfflineDisk::open(checkpoint).await
    }

    async fn spawn(config: Self::Config, work_dir: &Path) -> Result<(Self, ImageMetadata)> {
        let image = ImageMetadata {
            platform: config.platform.clone(),
        };
        let vm = Self::new(config)?;
        tokio::fs::create_dir(work_dir).await?;

        Ok((vm, image))
    }

    /// Scripted guests are immediately ready; setup commands still require script steps.
    async fn wait_until_ready(&self) -> Result<()> {
        Ok(())
    }

    async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        timeout: Option<Duration>,
    ) -> Result<CommandOutput> {
        let response = self
            .respond(Request::Exec {
                command: command.into(),
                stdin: input.into(),
                timeout,
            })
            .await?;
        let Response::Output {
            stdout,
            stderr,
            exit_code,
        } = response
        else {
            unreachable!("scenario validated at construction")
        };

        Ok(CommandOutput {
            stdout,
            stderr,
            exit_code,
        })
    }

    async fn scp_to(&self, source: &Path, destination: &str) -> Result<()> {
        let content = tokio::fs::read(source).await?;
        self.respond(Request::Upload {
            destination: destination.into(),
            content,
        })
        .await?;

        Ok(())
    }

    /// Consumption ends this instance. Use assert_finished before cleanup when required.
    async fn kill(self) -> Result<()> {
        Ok(())
    }
}
