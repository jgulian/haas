use serde::{Deserialize, Serialize};

use super::config::Workspace;
use super::connection::Connection;
use super::session::Session;
use crate::exec_server::ExecServer;
use harness::{TurnEffect, TurnEvent, Turns};
use machine::{Capability, CapabilityAddress, Control};

/// The agent an [`super::AppServer`] runs: when its VM is on, and its Codex
/// session there. Both are saved together as plain data, so they match in any
/// checkpoint.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Agent {
    pub(super) turns: Turns,
    pub(super) session: Session,
}

impl Agent {
    /// Makes `effects`, which `turns` gave, in order. The exec server of the
    /// agent's `workspace`, if it has one, is told about its turns.
    pub(super) fn make(
        &mut self,
        control: &Control,
        connection: &Connection,
        workspace: Option<Workspace>,
        effects: Vec<TurnEffect>,
    ) {
        for effect in effects {
            match effect {
                TurnEffect::RequestCheckpoint(change) => control.request_checkpoint(false, change),
                TurnEffect::TellWorkspace(event) => {
                    if let Some(workspace) = workspace {
                        tell_workspace(control, workspace.instance, event);
                    }
                }
                TurnEffect::GiveAgent(message) => self.session.on_user_message(connection, message),
            }
        }
    }
}

/// Sends `event` to the exec server on the instance `workspace`.
fn tell_workspace(control: &Control, workspace: usize, event: TurnEvent) {
    let exec_server = CapabilityAddress {
        machine: workspace,
        name: ExecServer::name().to_owned(),
    };
    let message = rmpv::ext::to_value(event).expect("A TurnEvent serializes to msgpack");

    control.send_message(exec_server, message);
}
