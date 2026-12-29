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
    let at_the_turn_s_end = turns.on_turn_ended();
    let before_a_checkpoint = turns.on_request(steer());
    turns.on_checkpoint_complete(false);
    let with_the_vm_on = turns.on_request(steer());
    turns.on_checkpoint_complete(true);
    let with_the_vm_shut_down = turns.on_request(steer());

    // Checks
    assert_eq!(
        at_the_turn_s_end,
        [
            TurnEffect::RequestCheckpoint(VmStateChange::Shutdown),
            TurnEffect::TellWorkspace(TurnEvent::Ended),
        ]
    );
    assert_eq!((before_a_checkpoint, with_the_vm_on), (vec![], vec![]));
    assert_eq!(
        with_the_vm_shut_down,
        [
            TurnEffect::RequestCheckpoint(VmStateChange::Boot),
            TurnEffect::TellWorkspace(TurnEvent::Started),
        ]
    );
}
