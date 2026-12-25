use std::path::Path;
use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::{Value, json};

use super::client::CHANNEL_NAME;
use super::config::AppServerConfig;
use super::save::AppServerSave;
use super::session::Session;
use crate::binary;
use crate::exec_server::PORT as EXEC_SERVER_PORT;
use domain::shell::GuestCommand;
use domain::{DriveError, Fault};
use haas_guest_tools::PATH as GUEST_TOOLS_PATH;
use harness::UserMessage;
use machine::{Capability, CapabilityAddress, CapabilityEvent, Control};

const HOME: &str = "/opt/haas/codex";

/// Where Codex is told its model and its MCP servers are. Nothing listens there
/// yet.
const MODEL_AND_MCP_URL: &str = "http://127.0.0.1:8081";

const APP_SERVER_BINARY_NAME: &str = "codex-app-server";
const APP_SERVER_BINARY_SHA256: &str =
    "5730d9931eb51d49576f4ce26062cb8f7ebd0bc18ab8d80b4e7f45529f06c08d";

/// Guest setup and host capability for `codex-app-server`, which runs the
/// agent's turns in its [`Session`].
pub struct AppServer {
    /// What the app server was configured with, which is saved with its
    /// session.
    config: AppServerConfig,
    model_catalog: Value,
    /// A `-c` override that gives Codex each MCP server's address.
    mcp_servers: String,
    control: Control,
    /// The agent's session, which each hook hands its event to in one go, so a
    /// save, which comes between hooks, sees all of the event's changes or
    /// none.
    session: Mutex<Session>,
}

#[async_trait]
impl Capability for AppServer {
    fn load(state: rmpv::Value, control: Control) -> Self {
        let AppServerSave { config, session } = AppServerSave::from(state);
        let mut model: Value = serde_json::from_str(include_str!("model_defaults.json"))
            .expect("The model defaults are JSON");
        model["slug"] = json!(config.model);
        model["display_name"] = json!(config.model);
        model["default_reasoning_level"] = json!(config.reasoning_effort);
        model["context_window"] = json!(config.context_window);
        model["max_context_window"] = json!(config.context_window);
        model["model_messages"] = json!({"instructions_template": include_str!("instructions.md")});

        // Names and URLs as JSON strings are TOML strings too.
        let mcp_servers: Vec<String> = config
            .mcp_servers
            .iter()
            .map(|name| {
                let url = format!("{MODEL_AND_MCP_URL}/mcp/{name}");
                format!(r#"{} = {{ url = {} }}"#, json!(name), json!(url))
            })
            .collect();

        AppServer {
            config,
            model_catalog: json!({"models": [model]}),
            mcp_servers: format!("mcp_servers={{ {} }}", mcp_servers.join(", ")),
            control,
            session: Mutex::new(session),
        }
    }

    fn save(&self) -> rmpv::Value {
        rmpv::Value::from(AppServerSave {
            config: self.config.clone(),
            session: self.session.lock().unwrap().clone(),
        })
    }

    fn on_prepare(&mut self) -> Result<(), Fault> {
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");
        let mut write = || -> Result<(), DriveError> {
            drive.create_directory(Path::new(HOME))?;
            drive.write(
                &Path::new(HOME).join("model_catalog.json"),
                self.model_catalog.to_string().as_bytes(),
            )?;
            binary::install(
                APP_SERVER_BINARY_NAME,
                APP_SERVER_BINARY_SHA256,
                &mut *drive,
            )
        };
        write().map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for codex app server"),
            error => {
                panic!("Putting codex app server on the drive only fails on a full disk: {error:?}")
            }
        })?;
        drop(drive);
        self.control.open_channel(CHANNEL_NAME);

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let launch = GuestCommand::new(&[
            "sh",
            "-c",
            r#""$0" "$@" </dev/null >/dev/null 2>&1"#,
            GUEST_TOOLS_PATH,
            "start",
            "--channel",
            CHANNEL_NAME,
            "env",
            &format!("CODEX_HOME={HOME}"),
            &format!(
                "CODEX_EXEC_SERVER_URL=ws://{}:{EXEC_SERVER_PORT}",
                self.config.exec_server
            ),
            "/usr/local/bin/codex-app-server",
            "--listen",
            "stdio://",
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
            &format!(
                r#"model_providers.haas={{ name = "haas", base_url = "{MODEL_AND_MCP_URL}/v1", wire_api = "responses" }}"#
            ),
        ]);
        shell.run(&launch).await?.succeeded()?;
        self.session.lock().unwrap().on_boot(&self.control);

        Ok(())
    }

    async fn on_event(&self, _event: CapabilityEvent) -> Result<(), Fault> {
        Ok(())
    }

    async fn on_channel_message(&self, channel: &str, message: rmpv::Value) -> Result<(), Fault> {
        assert_eq!(
            channel, CHANNEL_NAME,
            "AppServer only receives messages from its own channel"
        );
        let json = message
            .as_str()
            .ok_or(Fault::Guest("codex app server: A message that isn't text"))?;
        let value: Value = serde_json::from_str(json)
            .map_err(|_| Fault::Guest("codex app server: A message that isn't JSON"))?;

        self.session
            .lock()
            .unwrap()
            .on_app_server_message(&self.control, &self.config.model, value)
    }

    /// Takes a [`UserMessage`] from the harness on this machine.
    async fn on_capability_message(
        &self,
        _sender: CapabilityAddress,
        message: rmpv::Value,
    ) -> Result<(), Fault> {
        let message: UserMessage =
            rmpv::ext::from_value(message).expect("The harness sends the agent user messages");
        self.session
            .lock()
            .unwrap()
            .on_user_message(&self.control, message);

        Ok(())
    }
}
