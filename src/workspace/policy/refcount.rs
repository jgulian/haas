use std::collections::HashMap;

use anyhow::{Result, anyhow};

use super::{ResidencyAction, WorkspaceResidencyPolicy, WorkspaceResidencySource};
use crate::workspace::WorkspaceHint;

/// Counts active turns per workspace: the last finished turn hibernates its VM, others persist it.
#[derive(Default)]
pub struct RefCountedTurnPolicy {
    active_turns: HashMap<String, usize>,
}

impl WorkspaceResidencyPolicy for RefCountedTurnPolicy {
    fn on_hint<W: WorkspaceResidencySource>(
        &mut self,
        workspace_id: &str,
        hint: WorkspaceHint,
        _workspaces: &HashMap<String, W>,
    ) -> Result<Vec<ResidencyAction>> {
        let active_turns = self.active_turns.get(workspace_id).copied().unwrap_or(0);
        match hint {
            WorkspaceHint::TurnStarted => {
                let started = active_turns + 1;
                self.active_turns.insert(workspace_id.to_owned(), started);
                Ok(vec![ResidencyAction::Resume {
                    workspace_id: workspace_id.to_owned(),
                }])
            }
            WorkspaceHint::TurnFinished => {
                let remaining = active_turns
                    .checked_sub(1)
                    .ok_or_else(|| anyhow!("turn finished without an active turn"))?;
                if remaining == 0 {
                    self.active_turns.remove(workspace_id);
                    Ok(vec![ResidencyAction::Hibernate {
                        workspace_id: workspace_id.to_owned(),
                    }])
                } else {
                    self.active_turns.insert(workspace_id.to_owned(), remaining);
                    Ok(vec![ResidencyAction::Persist {
                        workspace_id: workspace_id.to_owned(),
                    }])
                }
            }
        }
    }

    fn forget(&mut self, workspace_id: &str) {
        self.active_turns.remove(workspace_id);
    }
}

#[cfg(test)]
#[path = "../../../tests/autogen/workspace_policy.rs"]
mod tests;
