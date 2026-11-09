use std::{
    any::{Any, type_name},
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    Capability, GuestTools, NetworkRelay, SessionControl, VmControl, VmStateChange,
    stored_capability::StoredCapability,
};
use crate::domain::{
    DomainSpecification, GuestFault,
    channel::{Channels, CheckpointedReceiver, CheckpointedSender},
    shell::GuestShell,
};

type ChannelEnds = (CheckpointedSender<Value>, CheckpointedReceiver<Value>);

struct OpenedChannels(Arc<Mutex<HashMap<String, ChannelEnds>>>);

impl VmControl for OpenedChannels {
    fn connect_channel(
        &self,
        name: &str,
    ) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>) {
        self.0
            .lock()
            .unwrap()
            .remove(name)
            .expect("A capability connects once to a channel its setup recorded")
    }
}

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

    pub(crate) fn setup(&self, specification: &mut dyn DomainSpecification) {
        for capability in &self.added {
            capability.setup(None, specification);
        }
    }

    pub(crate) async fn start(
        &mut self,
        channels: &Channels,
        recorded: &[String],
        shell: &mut dyn GuestShell,
        log: &str,
    ) -> Result<(), GuestFault> {
        let opened = recorded
            .iter()
            .map(|name| (name.clone(), channels.open(name)))
            .collect();
        let opened = Arc::new(Mutex::new(opened));
        for capability in &mut self.added {
            capability.attach(
                None,
                Box::new(OpenedChannels(opened.clone())),
                Box::new(UnwiredSessionControl),
            );
            capability.install(shell).await?;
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
