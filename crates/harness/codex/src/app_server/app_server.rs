use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio::time;

use super::agent::Agent;
use super::client::CHANNEL_NAME;
use super::config::AppServerConfig;
use super::save::AppServerSave;
use super::session::SessionEvent;
use crate::binary;
use crate::exec_server::PORT as EXEC_SERVER_PORT;
use domain::shell::GuestCommand;
use domain::{DriveError, Fault};
use haas_guest_tools::PATH as GUEST_TOOLS_PATH;
use harness::{History, SendMessageRequest, TurnEffect, UserMessageReader};
use machine::{Capability, CapabilityAddress, CapabilityEvent, Control};
use open_responses::Item;

const HOME: &str = "/opt/haas/codex";

/// How long Codex has to answer with the agent's history. A checkpoint waits for
/// the answer, and a guest that never gives it would hold the checkpoint up.
const HISTORY_TIMEOUT: Duration = Duration::from_secs(5);

const APP_SERVER_BINARY_NAME: &str = "codex-app-server";
const APP_SERVER_BINARY_SHA256: &str =
    "5730d9931eb51d49576f4ce26062cb8f7ebd0bc18ab8d80b4e7f45529f06c08d";

/// Guest setup and host capability for `codex-app-server`, which runs a
/// session's [`Agent`] with the harness library: it gives the agent the
/// session's user messages, has its VM on only during its turns, and writes its
/// history to the database at each checkpoint.
pub struct AppServer {
    /// What the app server was configured with, which is saved with its agent.
    config: AppServerConfig,
    model_catalog: Value,
    /// A `-c` override that gives Codex each MCP server's address.
    mcp_servers: String,
    control: Control,
    /// Where the session's user messages are, and its agent's history.
    database: PgPool,
    user_messages: UserMessageReader,
    /// The agent, which each hook hands its event to in one go, so a save,
    /// which comes between hooks, sees all of the event's changes or none.
    agent: Mutex<Agent>,
    /// How much of the agent's history is in the database.
    history: AsyncMutex<History>,
    /// Where [`AppServer::add_history`] waits for the agent's history.
    history_read: Mutex<Option<oneshot::Sender<Option<Vec<Item>>>>>,
}

impl AppServer {
    /// Has `event` change the agent, makes the effects it gives, and tells the
    /// user message reader what it reads after.
    fn change_agent(&self, event: impl FnOnce(&mut Agent) -> Vec<TurnEffect>) {
        let mut agent = self.agent.lock().unwrap();
        let effects = event(&mut agent);
        agent.make(&self.control, self.config.workspace, effects);
        self.user_messages.read_after(agent.turns.reading_after());
    }

    /// Reads the agent's history from Codex, and adds what's new to the
    /// database, not committed ([`History::add`]), so the checkpoint holds
    /// where the history ends. It's the guest's fault when Codex doesn't answer
    /// in [`HISTORY_TIMEOUT`], or refuses after the turn ended. During a turn
    /// it can refuse, since the thread's first message may not be on its record
    /// yet, and the next checkpoint reads the history again.
    async fn add_history(&self) -> Result<(), Fault> {
        let (reading, read) = oneshot::channel();
        let in_turn = {
            let mut agent = self.agent.lock().unwrap();
            if !agent.session.read_history(&self.control) {
                return Ok(());
            }
            *self.history_read.lock().unwrap() = Some(reading);

            agent.session.in_turn()
        };

        let history = time::timeout(HISTORY_TIMEOUT, read)
            .await
            .map_err(|_| Fault::Guest("codex app server: No history within 5 seconds"))?
            .expect("The app server outlives its hook");
        match history {
            Some(history) => {
                let session = self.control.instance().session;
                self.history
                    .lock()
                    .await
                    .add(&self.database, session, history)
                    .await;
            }
            None if in_turn => {}
            None => {
                return Err(Fault::Guest(
                    "codex app server: It refused to give the history",
                ));
            }
        }

        Ok(())
    }

    /// Commits the history the checkpoint holds ([`History::commit`]), and tells
    /// the agent's turns whether it holds the VM shut down. It's called before
    /// the machine runs on from `checkpoint`, so the VM is as `checkpoint` holds
    /// it, and its drive is offline exactly while it's shut down
    /// ([`domain::Domain::drive`]).
    async fn commit_history(&self, checkpoint: i64) {
        let session = self.control.instance().session;
        self.history
            .lock()
            .await
            .commit(&self.database, session, checkpoint)
            .await;

        let vm_shut_down = self.control.drive().is_some();
        self.change_agent(|agent| agent.turns.on_checkpoint_complete(vm_shut_down));
    }
}

#[async_trait]
impl Capability for AppServer {
    fn load(state: rmpv::Value, control: Control) -> Self {
        let AppServerSave {
            config,
            agent,
            history,
        } = AppServerSave::from(state);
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
                let url = format!(
                    "http://{}{}",
                    config.gateway,
                    AppServerConfig::mcp_path(name)
                );
                format!(r#"{} = {{ url = {} }}"#, json!(name), json!(url))
            })
            .collect();
        let database = harness::connect();
        let user_messages = UserMessageReader::start(
            database.clone(),
            control.clone(),
            CapabilityAddress {
                machine: control.instance().id,
                name: Self::name().to_owned(),
            },
            agent.turns.reading_after(),
        );

        AppServer {
            config,
            model_catalog: json!({"models": [model]}),
            mcp_servers: format!("mcp_servers={{ {} }}", mcp_servers.join(", ")),
            control,
            database,
            user_messages,
            agent: Mutex::new(agent),
            history: AsyncMutex::new(history),
            history_read: Mutex::new(None),
        }
    }

    fn save(&self) -> rmpv::Value {
        let history = self
            .history
            .try_lock()
            .expect("An app server is saved between hooks");

        rmpv::Value::from(AppServerSave {
            config: self.config.clone(),
            agent: self.agent.lock().unwrap().clone(),
            history: history.clone(),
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
                r#"model_providers.haas={{ name = "haas", base_url = "http://{}/v1", wire_api = "responses" }}"#,
                self.config.gateway
            ),
        ]);
        shell.run(&launch).await?.succeeded()?;
        self.agent.lock().unwrap().session.on_boot(&self.control);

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

        let event = self.agent.lock().unwrap().session.on_app_server_message(
            &self.control,
            &self.config.model,
            value,
        )?;
        match event {
            Some(SessionEvent::Ready) => self.change_agent(|agent| agent.turns.on_agent_ready()),
            Some(SessionEvent::TurnEnded) => self.change_agent(|agent| agent.turns.on_turn_ended()),
            Some(SessionEvent::HistoryRead(history)) => {
                let reading = self.history_read.lock().unwrap().take();
                let reading = reading.expect("Only a checkpoint reads the history");
                // It fails when the checkpoint stopped waiting, which faulted.
                let _ = reading.send(history);
            }
            None => {}
        }

        Ok(())
    }

    /// Takes a [`SendMessageRequest`] from the user message reader.
    async fn on_capability_message(
        &self,
        _sender: CapabilityAddress,
        message: rmpv::Value,
    ) -> Result<(), Fault> {
        let request: SendMessageRequest = rmpv::ext::from_value(message)
            .expect("The user message reader sends the agent its requests");
        self.change_agent(|agent| agent.turns.on_request(request));

        Ok(())
    }

    async fn on_event(&self, event: CapabilityEvent) -> Result<(), Fault> {
        match event {
            CapabilityEvent::CheckpointPreStateChange => self.add_history().await?,
            CapabilityEvent::CheckpointPostStateChange => {}
            CapabilityEvent::CheckpointComplete(checkpoint) => {
                self.commit_history(checkpoint).await;
            }
        }

        Ok(())
    }
}
