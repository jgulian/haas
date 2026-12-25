use super::{TurnEffect, TurnPhase, Turns};
use crate::{SendMessageRequest, TurnEvent, UserMessage};
use machine::VmStateChange;

#[test]
fn a_steer_after_a_turn_ends_is_read_once_a_checkpoint_holds_the_vm_shut_down() {
    // Setup
    let mut turns = Turns {
        phase: TurnPhase::Running,
        ..Turns::default()
    };
    let steer = || SendMessageRequest {
        id: 1,
        message: UserMessage::Steer {
            text: "hi".to_owned(),
        },
    };

    // Execution
    let effects = [
        turns.on_turn_ended(),
        turns.on_request(steer()),
        turns.on_checkpoint_complete(false),
        turns.on_request(steer()),
        turns.on_checkpoint_complete(true),
        turns.on_request(steer()),
    ];

    // Checks
    assert_eq!(
        effects,
        [
            vec![
                TurnEffect::RequestCheckpoint(VmStateChange::Shutdown),
                TurnEffect::TellWorkspace(TurnEvent::Ended),
            ],
            Vec::new(),
            vec![TurnEffect::RequestCheckpoint(VmStateChange::Shutdown)],
            Vec::new(),
            Vec::new(),
            vec![
                TurnEffect::RequestCheckpoint(VmStateChange::Boot),
                TurnEffect::TellWorkspace(TurnEvent::Started),
            ],
        ]
    );
}
