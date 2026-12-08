use super::{HarnessEffect, HarnessEvent, TurnPhase, TurnState};
use crate::database::SendMessageRequest;
use crate::{AgentEvent, TurnEvent, UserMessage};
use machine::{CapabilityAddress, VmStateChange};

#[test]
fn a_steer_after_a_turn_ends_is_read_once_a_checkpoint_holds_the_vm_shut_down() {
    // Setup
    let agent = CapabilityAddress {
        machine: 1,
        name: "agent".to_owned(),
    };
    let mut turn = TurnState {
        phase: TurnPhase::Running {
            agent: agent.clone(),
        },
        ..TurnState::default()
    };
    let steer = || {
        HarnessEvent::Request(SendMessageRequest {
            id: 1,
            message: UserMessage::Steer {
                text: "hi".to_owned(),
            },
        })
    };

    // Execution
    let effects = [
        HarnessEvent::Agent {
            agent,
            event: AgentEvent::TurnEnded {
                history: Vec::new(),
            },
        },
        steer(),
        HarnessEvent::CheckpointComplete {
            checkpoint: 1,
            vm_shut_down: false,
        },
        steer(),
        HarnessEvent::CheckpointComplete {
            checkpoint: 2,
            vm_shut_down: true,
        },
        steer(),
    ]
    .map(|event| turn.on_event(event));

    // Checks
    assert_eq!(
        effects,
        [
            vec![
                HarnessEffect::AddHistoryEntries(Vec::new()),
                HarnessEffect::RequestCheckpoint(VmStateChange::Shutdown),
                HarnessEffect::TellTurnListeners(TurnEvent::Ended),
            ],
            Vec::new(),
            vec![
                HarnessEffect::CommitHistoryEntries {
                    checkpoint: 1,
                    length: 0,
                },
                HarnessEffect::RequestCheckpoint(VmStateChange::Shutdown),
            ],
            Vec::new(),
            vec![HarnessEffect::CommitHistoryEntries {
                checkpoint: 2,
                length: 0,
            }],
            vec![
                HarnessEffect::RequestCheckpoint(VmStateChange::Boot),
                HarnessEffect::TellTurnListeners(TurnEvent::Started),
            ],
        ]
    );
}
