#[cfg(test)]
mod tests;

use std::path::Path;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::{EXEC_SERVER, app_server::PORT};
use crate::{
    domain::{
        Capability, DomainControl, DomainSpecification, DriveError, Fault, GuestCommand,
        GuestShell, PROGRAMS, SessionControl, SetupKind,
    },
    harness::HarnessConfiguration,
    util::checkpoint_queue::{CheckpointedReceiver, CheckpointedSender, Sent},
};

const HOME: &str = "/opt/haas/codex";

pub(super) struct AppServerProgram {
    model_catalog: Value,
}

#[derive(Default)]
pub(crate) struct ExecServerProgram {
    to_guest: Option<Mutex<CheckpointedSender<rmpv::Value>>>,
    from_guest: Option<Mutex<CheckpointedReceiver<rmpv::Value>>>,
}

impl ExecServerProgram {
    /// Sends the exec server `message`, which crosses the channel as its JSON text.
    pub(crate) async fn send(&self, message: Value) {
        self.to_guest
            .as_ref()
            .expect("The exec server is attached at boot")
            .lock()
            .await
            .send(rmpv::Value::from(message.to_string()));
    }

    pub(crate) async fn receive(&self) -> Result<Value, Fault> {
        let from_guest = self
            .from_guest
            .as_ref()
            .expect("The exec server is attached at boot");

        match from_guest.lock().await.receive().await {
            Some(Sent::Message(message)) => message
                .as_str()
                .and_then(|json| serde_json::from_str(json).ok())
                .ok_or(Fault::Guest("codex_exec_server: A message that isn't JSON")),
            Some(Sent::Checkpoint) => unreachable!("Nothing checkpoints a channel yet"),
            None => Err(Fault::Guest("codex_exec_server: The channel ended")),
        }
    }
}

impl AppServerProgram {
    pub(super) fn new(setup: &HarnessConfiguration) -> AppServerProgram {
        let mut model: Value = serde_json::from_str(include_str!("model_defaults.json"))
            .expect("The model defaults are JSON");
        model["slug"] = json!(setup.model);
        model["display_name"] = json!(setup.model);
        model["default_reasoning_level"] = json!(setup.reasoning_effort);
        model["context_window"] = json!(setup.context_window);
        model["max_context_window"] = json!(setup.context_window);
        model["model_messages"] = json!({"instructions_template": include_str!("instructions.md")});

        AppServerProgram {
            model_catalog: json!({"models": [model]}),
        }
    }
}

#[async_trait]
impl Capability for AppServerProgram {
    type State = ();

    fn setup(
        &self,
        kind: SetupKind<'_, ()>,
        _specification: &mut dyn DomainSpecification,
    ) -> Result<(), DriveError> {
        if let SetupKind::Startup(drive) = kind {
            drive.create_directory(Path::new(HOME))?;
            drive.write(
                &Path::new(HOME).join("app_server.py"),
                include_bytes!("app_server.py"),
            )?;
            drive.write(
                &Path::new(HOME).join("model_catalog.json"),
                self.model_catalog.to_string().as_bytes(),
            )?;
        }

        Ok(())
    }

    fn attach(
        &mut self,
        _state: Option<()>,
        _domain_control: Box<dyn DomainControl>,
        _session_control: Box<dyn SessionControl>,
    ) {
    }

    async fn start(&self, shell: &mut dyn GuestShell, _log: &str) -> Result<(), Fault> {
        let launch = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/app_server.py" "$@" </dev/null"#,
            HOME,
            "env",
            &format!("CODEX_HOME={HOME}"),
            "CODEX_EXEC_SERVER_URL=ws://127.0.0.1:8080/exec",
            "/usr/local/bin/codex-app-server",
            "--listen",
            &format!("ws://127.0.0.1:{PORT}"),
            "-c",
            r#"web_search="disabled""#,
            "-c",
            "tools.experimental_request_user_input.enabled=false",
            "-c",
            &format!(r#"model_catalog_json="{HOME}/model_catalog.json""#),
            "-c",
            r#"model_provider="haas""#,
            "-c",
            r#"model_providers.haas={ name = "haas", base_url = "http://127.0.0.1:8080/v1", wire_api = "responses" }"#,
        ]);

        shell.run(&launch).await?.succeeded()?;

        Ok(())
    }

    fn save(&self) {}
}

#[async_trait]
impl Capability for ExecServerProgram {
    type State = ();

    fn setup(
        &self,
        kind: SetupKind<'_, ()>,
        specification: &mut dyn DomainSpecification,
    ) -> Result<(), DriveError> {
        specification.add_channel(EXEC_SERVER);
        if let SetupKind::Startup(drive) = kind {
            drive.write(
                &Path::new(PROGRAMS).join("codex_exec_server.py"),
                include_bytes!("exec_server.py"),
            )?;
        }

        Ok(())
    }

    fn attach(
        &mut self,
        _state: Option<()>,
        domain_control: Box<dyn DomainControl>,
        _session_control: Box<dyn SessionControl>,
    ) {
        let (to_guest, from_guest) = domain_control.connect_channel(EXEC_SERVER);
        self.to_guest = Some(Mutex::new(to_guest));
        self.from_guest = Some(Mutex::new(from_guest));
    }

    /// Nothing, since the guest's channels start its program.
    async fn start(&self, _shell: &mut dyn GuestShell, _log: &str) -> Result<(), Fault> {
        Ok(())
    }

    fn save(&self) {}
}
