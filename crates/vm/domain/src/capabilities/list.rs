use std::{
    any::{Any, type_name},
    collections::BTreeMap,
    path::Path,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::stored_capability::StoredCapability;
use super::{Capability, SessionControl, SetupKind, VmStateChange};
use crate::{DomainControl, DomainSpecification, DriveError, Fault, PROGRAMS, shell::GuestShell};

struct UnwiredSessionControl;

impl SessionControl for UnwiredSessionControl {
    fn request_checkpoint(&self, _frozen: bool, _state_change: VmStateChange) {
        unimplemented!("A capability requesting a checkpoint")
    }
}

pub struct Capabilities {
    added: Vec<Box<dyn StoredCapability>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CapabilitiesSave(BTreeMap<String, Value>);

impl Capabilities {
    pub fn new() -> Capabilities {
        Capabilities { added: Vec::new() }
    }

    pub fn add<C: Capability>(&mut self, capability: C) {
        assert!(
            self.added
                .iter()
                .all(|added| added.name() != type_name::<C>()),
            "Each capability is added once"
        );
        self.added.push(Box::new(capability));
    }

    pub fn get<C: Capability>(&self) -> Option<&C> {
        self.added.iter().find_map(|added| {
            let added: &dyn Any = &**added;
            added.downcast_ref()
        })
    }

    pub fn setup(
        &self,
        kind: SetupKind<'_, CapabilitiesSave>,
        specification: &mut dyn DomainSpecification,
    ) -> Result<(), Fault> {
        let set_up = match kind {
            SetupKind::Startup(drive) => {
                let mut set_up = drive.create_directory(Path::new(PROGRAMS));
                for capability in &self.added {
                    set_up = set_up
                        .and_then(|()| capability.setup(SetupKind::Startup(drive), specification));
                }

                set_up
            }
            SetupKind::Recover(save) => self.added.iter().try_for_each(|capability| {
                capability.setup(
                    SetupKind::Recover(&save.0[capability.name()]),
                    specification,
                )
            }),
        };

        set_up.map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for the capabilities"),
            error => panic!("Setting up the capabilities only fails on a full disk: {error:?}"),
        })
    }

    pub fn attach<C: DomainControl + Clone + 'static>(
        &mut self,
        save: Option<&CapabilitiesSave>,
        control: &C,
    ) {
        for capability in &mut self.added {
            let state = save.map(|save| save.0[capability.name()].clone());
            capability.attach(
                state,
                Box::new(control.clone()),
                Box::new(UnwiredSessionControl),
            );
        }
    }

    /// After the guest's channels started.
    pub async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), Fault> {
        for capability in &self.added {
            capability.start(shell, log).await?;
        }

        Ok(())
    }

    pub fn save(&self) -> CapabilitiesSave {
        CapabilitiesSave(
            self.added
                .iter()
                .map(|capability| (capability.name().to_owned(), capability.save()))
                .collect(),
        )
    }
}
