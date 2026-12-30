use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time;

use super::agent::Agent;
use super::config::AppServerConfig;
use super::connection::{Connection, PORT};
use super::save::AppServerSave;
use super::session::SessionEvent;
use crate::binary;
use crate::exec_server::PORT as EXEC_SERVER_PORT;
use domain::shell::GuestCommand;
use domain::{DriveError, Fault};
use haas_guest_tools::PATH as GUEST_TOOLS_PATH;
use harness::{History, SendMessageRequest, TurnEffect, UserMessageReader, WORKSPACE};
use machine::{Capability, CapabilityAddress, CapabilityEvent, Control};
use open_responses::Item;

const HOME: &str = "/opt/haas/codex";

/// How long Codex has to answer everything it was asked, last the agent's
/// history. A checkpoint waits for the answers, and a guest that never gives
/// them would hold the checkpoint up.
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
    /// What the host proves itself to the app server with, since the session's
    /// other guests reach it too.
    token: String,
    connection: Connection,
    /// Where the session's user messages are, and its agent's history.
    database: PgPool,
    user_messages: UserMessageReader,
    /// The agent, which each hook hands its event to in one go, so a save,
    /// which comes between hooks, sees all of the event's changes or none.
    agent: Mutex<Agent>,
    /// How much of the agent's history is in the database.
    history: AsyncMutex<History>,
}

impl AppServer {
    /// Has `event` change the agent, makes the effects it gives, and tells the
    /// user message reader what it reads after.
    fn change_agent(&self, event: impl FnOnce(&mut Agent) -> Vec<TurnEffect>) {
        let mut agent = self.agent.lock().unwrap();
        let effects = event(&mut agent);
        agent.make(
            &self.control,
            &self.connection,
            self.config.workspace,
            effects,
        );
        self.user_messages.read_after(agent.turns.reading_after());
    }

    /// The address capability messages to this app server go to.
    fn address(control: &Control) -> CapabilityAddress {
        CapabilityAddress {
            machine: control.instance().id,
            name: AppServer::name().to_owned(),
        }
    }

    /// Connects to the app server a boot launched or a restore brought back, and
    /// has the agent open its thread there ([`super::session::Session::on_connect`]).
    fn connect(&self) {
        self.connection.open(
            &self.control,
            AppServer::address(&self.control),
            self.token.clone(),
        );
        self.agent
            .lock()
            .unwrap()
            .session
            .on_connect(&self.connection, self.config.workspace.is_some());
    }

    /// Hands the agent `message` from the app server, and gives what it meant,
    /// which the agent's turns were told.
    fn on_app_server_message(&self, message: Value) -> Result<Option<SessionEvent>, Fault> {
        let event = self.agent.lock().unwrap().session.on_app_server_message(
            &self.connection,
            &self.config.model,
            message,
        )?;
        match event {
            Some(SessionEvent::Ready) => self.change_agent(|agent| agent.turns.on_agent_ready()),
            Some(SessionEvent::TurnEnded) => self.change_agent(|agent| agent.turns.on_turn_ended()),
            Some(SessionEvent::HistoryRead(_)) | None => {}
        }

        Ok(event)
    }

    /// Takes messages from the app server until the agent's session is settled
    /// ([`super::session::Session::settled`]), and gives the agent's history if one of them had
    /// it ([`SessionEvent::HistoryRead`]).
    async fn settle(&self) -> Result<Option<Vec<Item>>, Fault> {
        let mut history = None;
        while !self.agent.lock().unwrap().session.settled() {
            let message = self.connection.receive().await?;
            if let Some(SessionEvent::HistoryRead(read)) = self.on_app_server_message(message)? {
                history = read;
            }
        }

        Ok(history)
    }

    /// Settles the agent's session and reads its history from Codex, and gives
    /// it if there is one yet. It's the guest's fault when Codex refuses after
    /// the turn ended. During a turn it can refuse, since the thread's first
    /// message may not be on its record yet, and the next checkpoint reads the
    /// history again.
    async fn read_history(&self) -> Result<Option<Vec<Item>>, Fault> {
        self.settle().await?;
        let in_turn = {
            let mut agent = self.agent.lock().unwrap();
            if !agent.session.read_history(&self.connection) {
                return Ok(None);
            }

            agent.session.in_turn()
        };

        let history = self.settle().await?;
        if history.is_none() && !in_turn {
            return Err(Fault::Guest(
                "codex app server: It refused to give the history",
            ));
        }

        Ok(history)
    }

    /// Adds what's new of the agent's history ([`Self::read_history`]) to the
    /// database, not committed ([`History::add`]), so the checkpoint holds
    /// where the history ends, and an agent whose session is settled. There's
    /// neither to do while the thread is opening after a boot. It's the guest's
    /// fault when Codex takes longer than [`HISTORY_TIMEOUT`].
    async fn add_history(&self) -> Result<(), Fault> {
        if !self.connection.is_open() || self.agent.lock().unwrap().session.opening() {
            return Ok(());
        }

        let history = time::timeout(HISTORY_TIMEOUT, self.read_history())
            .await
            .map_err(|_| Fault::Guest("codex app server: No history within 5 seconds"))??;
        if let Some(history) = history {
            let session = self.control.instance().session;
            self.history
                .lock()
                .await
                .add(&self.database, session, history)
                .await;
        }

        Ok(())
    }

    /// Commits the history the checkpoint holds ([`History::commit`]), and tells
    /// the agent's turns whether it holds the VM shut down.
    async fn commit_history(&self, checkpoint: i64, vm_shut_down: bool) {
        let session = self.control.instance().session;
        self.history
            .lock()
            .await
            .commit(&self.database, session, checkpoint)
            .await;

        self.change_agent(|agent| {
            agent.turns.on_checkpoint_complete(vm_shut_down);

            Vec::new()
        });
    }
}

#[async_trait]
impl Capability for AppServer {
    fn load(state: rmpv::Value, control: Control) -> Self {
        let AppServerSave {
            config,
            token,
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
            &control,
            AppServer::address(&control),
            agent.turns.reading_after(),
        );

        AppServer {
            config,
            model_catalog: json!({"models": [model]}),
            mcp_servers: format!("mcp_servers={{ {} }}", mcp_servers.join(", ")),
            control,
            token,
            connection: Connection::default(),
            database,
            user_messages,
            agent: Mutex::new(agent),
            history: AsyncMutex::new(history),
        }
    }

    fn save(&self) -> rmpv::Value {
        let history = self
            .history
            .try_lock()
            .expect("An app server is saved between hooks");

        rmpv::Value::from(AppServerSave {
            config: self.config.clone(),
            token: self.token.clone(),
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
        })
    }

    /// Launches Codex's app server, and returns once it's listening.
    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let exec_server = match self.config.workspace {
            Some(workspace) => format!("ws://{}:{EXEC_SERVER_PORT}", workspace.exec_server),
            None => {
                let make_workspace = GuestCommand::new(&["mkdir", "-p", WORKSPACE]);
                shell.run(&make_workspace).await?.succeeded()?;

                // Codex runs commands itself when the URL is empty.
                String::new()
            }
        };
        let launch = GuestCommand::new(&[
            "sh",
            "-c",
            r#""$0" "$@" </dev/null >/dev/null 2>&1"#,
            GUEST_TOOLS_PATH,
            "start",
            // Codex says it's listening on its stderr. Its logs, which come
            // there too, are off, so that's the first line.
            "--ready-line",
            "codex app-server",
            "sh",
            "-c",
            r#"exec "$0" "$@" 2>&1"#,
            "env",
            "RUST_LOG=off",
            &format!("CODEX_HOME={HOME}"),
            &format!("CODEX_EXEC_SERVER_URL={exec_server}"),
            "/usr/local/bin/codex-app-server",
            "--listen",
            &format!("ws://0.0.0.0:{PORT}"),
            "--ws-auth",
            "capability-token",
            "--ws-token-sha256",
            &format!("{:x}", Sha256::digest(&self.token)),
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
        self.agent.lock().unwrap().session.on_boot();

        Ok(())
    }

    /// Takes a [`SendMessageRequest`] from the user message reader, or nil when
    /// there's a message from the app server to take ([`Connection::open`]).
    async fn on_capability_message(
        &self,
        _sender: CapabilityAddress,
        message: rmpv::Value,
    ) -> Result<(), Fault> {
        if message.is_nil() {
            if let Some(received) = self.connection.take_received() {
                self.on_app_server_message(received?)?;
            }

            return Ok(());
        }
        let request: SendMessageRequest = rmpv::ext::from_value(message)
            .expect("The user message reader sends the agent its requests");
        self.change_agent(|agent| agent.turns.on_request(request));

        Ok(())
    }

    /// A completed checkpoint is where the connection is made, since a VM only
    /// boots in one: before the first run with the VM on, after a boot or a
    /// restore. A run after that keeps the connection, until a checkpoint shuts
    /// the VM down.
    async fn on_event(&self, event: CapabilityEvent) -> Result<(), Fault> {
        match event {
            CapabilityEvent::CheckpointPreStateChange => self.add_history().await?,
            CapabilityEvent::CheckpointPostStateChange => {}
            CapabilityEvent::CheckpointComplete(checkpoint) => {
                // The VM is as the checkpoint holds it, and its drive is offline
                // exactly while it's shut down ([`domain::Domain::drive`]).
                let vm_shut_down = self.control.drive().is_some();
                self.commit_history(checkpoint, vm_shut_down).await;

                if vm_shut_down {
                    self.connection.close();
                } else if !self.connection.is_open() {
                    self.connect();
                }
            }
        }

        Ok(())
    }
}
