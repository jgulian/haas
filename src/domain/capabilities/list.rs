use std::{
    any::{Any, type_name},
    collections::BTreeMap,
    path::Path,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    Capability, GuestTools, NetworkRelay, SessionControl, SetupKind, VmStateChange,
    stored_capability::StoredCapability,
};
use crate::domain::{
    DomainControl, DomainDrive, DomainSpecification, DriveError, Fault, GuestFault, PROGRAMS,
    shell::GuestShell,
};

struct UnwiredSessionControl;

impl SessionControl for UnwiredSessionControl {
    fn request_checkpoint(&self, _frozen: bool, _state_change: VmStateChange) {
        unimplemented!("A capability requesting a checkpoint")
    }
}

pub(crate) struct Capabilities {
    added: Vec<Box<dyn StoredCapability>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct CapabilitiesSave(BTreeMap<String, Value>);

impl Capabilities {
    pub(crate) fn new() -> Capabilities {
        let mut capabilities = Capabilities { added: Vec::new() };
        capabilities.add(GuestTools::default());
        capabilities.add(NetworkRelay::new());

        capabilities
    }

    pub(crate) fn add<C: Capability>(&mut self, capability: C) {
        assert!(
            self.added
                .iter()
                .all(|added| added.name() != type_name::<C>()),
            "Each capability is added once"
        );
        self.added.push(Box::new(capability));
    }

    pub(crate) fn get<C: Capability>(&self) -> Option<&C> {
        self.added.iter().find_map(|added| {
            let added: &dyn Any = &**added;
            added.downcast_ref()
        })
    }

    pub(crate) fn setup(
        &self,
        specification: &mut dyn DomainSpecification,
        drive: &mut dyn DomainDrive,
    ) -> Result<(), Fault> {
        let mut set_up = drive.create_directory(Path::new(PROGRAMS));
        for capability in &self.added {
            set_up =
                set_up.and_then(|()| capability.setup(SetupKind::Startup(drive), specification));
        }

        set_up.map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest(GuestFault(
                "Archive: It leaves no room for the capabilities".into(),
            )),
            error => panic!("Setting up the capabilities only fails on a full disk: {error:?}"),
        })
    }

    pub(crate) fn attach<C: DomainControl + Clone + 'static>(&mut self, control: &C) {
        for capability in &mut self.added {
            capability.attach(
                None,
                Box::new(control.clone()),
                Box::new(UnwiredSessionControl),
            );
        }
    }

    pub(crate) async fn start(
        &self,
        shell: &mut dyn GuestShell,
        log: &str,
    ) -> Result<(), GuestFault> {
        for capability in &self.added {
            capability.start(shell, log).await?;
        }

        Ok(())
    }

    pub(crate) fn save(&self) -> CapabilitiesSave {
        CapabilitiesSave(
            self.added
                .iter()
                .map(|capability| (capability.name().to_owned(), capability.save()))
                .collect(),
        )
    }
}
