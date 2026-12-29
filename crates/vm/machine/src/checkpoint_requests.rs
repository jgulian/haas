use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

use crate::VmStateChange;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CheckpointRequest {
    pub(crate) frozen: bool,
    pub(crate) state_change: VmStateChange,
}

/// The checkpoints a machine's capabilities requested and no checkpoint has
/// answered yet, oldest first. They're saved with the machine, so none is lost.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct CheckpointRequests {
    unanswered: VecDeque<CheckpointRequest>,
    /// Whether the coordinator was told of the first one, since the last
    /// checkpoint.
    #[serde(skip)]
    told: bool,
}

impl CheckpointRequests {
    pub(crate) fn add(&mut self, request: CheckpointRequest) {
        self.unanswered.push_back(request);
    }

    /// The first request, if the coordinator wasn't told of it.
    pub(crate) fn untold(&self) -> Option<&CheckpointRequest> {
        self.unanswered.front().filter(|_| !self.told)
    }

    /// Notes that the coordinator was told of the first request.
    pub(crate) fn mark_told(&mut self) {
        self.told = true;
    }

    /// Takes out the requests that the checkpoint being taken answers, and gives
    /// the change it makes to the VM for them. A checkpoint makes one change,
    /// so the second request with one waits for the next checkpoint, with
    /// every request after it. So does a frozen request that the coordinator
    /// wasn't told of, since the checkpoint may not be frozen.
    pub(crate) fn answer(&mut self) -> VmStateChange {
        let mut change = VmStateChange::None;
        while let Some(request) = self.unanswered.front() {
            let changes_again =
                change != VmStateChange::None && request.state_change != VmStateChange::None;
            if changes_again || (request.frozen && !self.told) {
                break;
            }

            if request.state_change != VmStateChange::None {
                change = request.state_change;
            }
            self.unanswered.pop_front();
            self.told = false;
        }

        change
    }
}
