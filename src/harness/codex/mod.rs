use serde::{Deserialize, Serialize};

use crate::domain::{ChannelEnd, GuestFault, GuestTools};

struct Codex {
    codex_app_server: ChannelEnd,
}

#[derive(Serialize, Deserialize)]
struct CodexState {}

impl Codex {
    const CHANNELS: &[&str] = &["codex-app-server"];

    async fn start(
        codex_app_server: ChannelEnd,
        guest_tools: &GuestTools,
    ) -> Result<Codex, GuestFault> {
        unimplemented!()
    }

    fn restore(state: CodexState, codex_app_server: ChannelEnd) -> Codex {
        unimplemented!()
    }

    async fn checkpoint(&self) -> Result<CodexState, GuestFault> {
        unimplemented!()
    }
}
