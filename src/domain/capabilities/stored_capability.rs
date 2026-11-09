use std::any::{Any, type_name};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;

use super::{Capability, SessionControl};
use crate::domain::{DomainControl, DomainSpecification, GuestFault, shell::GuestShell};

#[async_trait]
pub(super) trait StoredCapability: Any + Send + Sync {
    fn name(&self) -> &'static str;

    fn setup(&self, state: Option<&Value>, specification: &mut dyn DomainSpecification);

    fn attach(
        &mut self,
        state: Option<Value>,
        domain_control: Box<dyn DomainControl>,
        session_control: Box<dyn SessionControl>,
    );

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault>;

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault>;

    fn save(&self) -> Value;
}

#[async_trait]
impl<C: Capability> StoredCapability for C {
    fn name(&self) -> &'static str {
        type_name::<C>()
    }

    fn setup(&self, state: Option<&Value>, specification: &mut dyn DomainSpecification) {
        let state = state
            .map(|state| C::State::deserialize(state).expect("A capability's save is one it made"));
        Capability::setup(self, state.as_ref(), specification);
    }

    fn attach(
        &mut self,
        state: Option<Value>,
        domain_control: Box<dyn DomainControl>,
        session_control: Box<dyn SessionControl>,
    ) {
        let state = state.map(|state| {
            serde_json::from_value(state).expect("A capability's save is one it made")
        });
        Capability::attach(self, state, domain_control, session_control);
    }

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        Capability::install(self, shell).await
    }

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault> {
        Capability::start(self, shell, log).await
    }

    fn save(&self) -> Value {
        serde_json::to_value(Capability::save(self)).expect("A capability's save is JSON")
    }
}
