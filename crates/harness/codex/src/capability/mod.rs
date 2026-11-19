#[cfg(test)]
mod tests;

use std::{path::Path, process::Command};

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use super::{EXEC_SERVER, app_server::PORT, mcp};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::capabilities::{Capability, SessionControl, SetupKind};
use domain::shell::{GuestCommand, GuestShell};
use domain::{DomainControl, DomainDrive, DomainSpecification, DriveError, Fault, PROGRAMS};
use harness_standard::HarnessConfiguration;

const HOME: &str = "/opt/haas/codex";

//TODO: eventually cache this in a tmp directory
const RELEASE: &str = "rust-v0.166.0";

const TARGET: &str = "x86_64-unknown-linux-musl";

const APP_SERVER_BINARY: CodexBinary = CodexBinary {
    name: "codex-app-server",
    sha256: "5730d9931eb51d49576f4ce26062cb8f7ebd0bc18ab8d80b4e7f45529f06c08d",
};

const EXEC_SERVER_BINARY: CodexBinary = CodexBinary {
    name: "codex-exec-server",
    sha256: "79e4b41b564bc3190146389ecc95d6c05ba2a20d6503e025e5fcafb47db05849",
};

struct CodexBinary {
    name: &'static str,
    sha256: &'static str,
}

impl CodexBinary {
    fn install(&self, drive: &mut dyn DomainDrive) -> Result<(), DriveError> {
        let archive = format!(
            "https://github.com/openai/codex/releases/download/{RELEASE}/{}-{TARGET}.tar.gz",
            self.name
        );
        let download = Command::new("sh")
            .args([
                "-c",
                r#"curl -sSfL "$0" | tar -xzOf - "$1""#,
                &archive,
                &format!("{}-{TARGET}", self.name),
            ])
            .output()
            .expect("sh starts");
        assert!(
            download.status.success(),
            "{archive} downloads: {}",
            String::from_utf8_lossy(&download.stderr)
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(&download.stdout)),
            self.sha256,
            "{archive} holds the {} we pinned",
            self.name
        );
        let path = Path::new("/usr/local/bin").join(self.name);
        drive.write(&path, &download.stdout)?;

        drive.set_mode(&path, 0o755)
    }
}

pub(super) struct AppServerProgram {
    model_catalog: Value,
    /// A `-c` override that gives Codex each server at its address on the relay.
    mcp_servers: String,
}

#[derive(Default)]
pub struct ExecServerProgram {
    to_guest: Option<Mutex<CheckpointedSender<rmpv::Value>>>,
    from_guest: Option<Mutex<CheckpointedReceiver<rmpv::Value>>>,
}

impl ExecServerProgram {
    /// Sends the exec server `message`, which crosses the channel as its JSON text.
    pub async fn send(&self, message: Value) {
        self.to_guest
            .as_ref()
            .expect("The exec server is attached at boot")
            .lock()
            .await
            .send(rmpv::Value::from(message.to_string()));
    }

    pub async fn receive(&self) -> Result<Value, Fault> {
        let from_guest = self
            .from_guest
            .as_ref()
            .expect("The exec server is attached at boot");

        match from_guest.lock().await.receive().await {
            Some(message) => message
                .as_str()
                .and_then(|json| serde_json::from_str(json).ok())
                .ok_or(Fault::Guest("codex_exec_server: A message that isn't JSON")),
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

        // Names and URLs as JSON strings are TOML strings too.
        let mcp_servers: Vec<String> = setup
            .mcp_servers
            .keys()
            .map(|name| {
                let url = format!("http://127.0.0.1:8080{}{name}", mcp::PATH);
                format!(r#"{} = {{ url = {} }}"#, json!(name), json!(url))
            })
            .collect();

        AppServerProgram {
            model_catalog: json!({"models": [model]}),
            mcp_servers: format!("mcp_servers={{ {} }}", mcp_servers.join(", ")),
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
            APP_SERVER_BINARY.install(drive)?;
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
            &self.mcp_servers,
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
            EXEC_SERVER_BINARY.install(drive)?;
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
