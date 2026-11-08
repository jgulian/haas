#[cfg(test)]
mod tests;

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::Mutex;

use super::{EXEC_SERVER, app_server::PORT};
use crate::domain::{
    Capability, CheckpointedReceiver, CheckpointedSender, GuestCommand, GuestFault, GuestShell,
    PROGRAMS, Sent,
};

const HOME: &str = "/opt/haas/codex";

pub(super) struct AppServerProgram;

#[derive(Default)]
pub(super) struct ExecServerProgram {
    channel: Option<(
        Mutex<CheckpointedSender<Value>>,
        Mutex<CheckpointedReceiver<Value>>,
    )>,
}

impl ExecServerProgram {
    pub(super) async fn send(&self, message: Value) {
        let (to_guest, _) = self
            .channel
            .as_ref()
            .expect("The exec server is attached at boot");
        to_guest.lock().await.send(message);
    }

    pub(super) async fn receive(&self) -> Result<Value, GuestFault> {
        let (_, from_guest) = self
            .channel
            .as_ref()
            .expect("The exec server is attached at boot");

        match from_guest.lock().await.receive().await {
            Some(Sent::Message(message)) => Ok(message),
            Some(Sent::Checkpoint) => unreachable!("Nothing checkpoints a channel yet"),
            None => Err(GuestFault(format!("{EXEC_SERVER}: The channel ended"))),
        }
    }
}

#[async_trait]
impl Capability for AppServerProgram {
    fn channel(&self) -> &'static str {
        "codex_app_server"
    }

    fn attach(
        &mut self,
        _to_guest: CheckpointedSender<Value>,
        _from_guest: CheckpointedReceiver<Value>,
    ) {
    }

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        let program = include_str!("app_server.py");
        shell
            .write(&format!("{HOME}/app_server.py"), program.as_bytes())
            .await
    }

    async fn start(&self, shell: &mut dyn GuestShell, _log: &str) -> Result<(), GuestFault> {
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
            r#"model_provider="haas""#,
            "-c",
            r#"model_providers.haas={ name = "haas", base_url = "http://127.0.0.1:8080/v1", wire_api = "responses" }"#,
        ]);

        shell.run(&launch).await?.succeeded(&launch)?;

        Ok(())
    }

    fn save(&self) -> Value {
        Value::Null
    }
}

#[async_trait]
impl Capability for ExecServerProgram {
    fn channel(&self) -> &'static str {
        EXEC_SERVER
    }

    fn attach(
        &mut self,
        to_guest: CheckpointedSender<Value>,
        from_guest: CheckpointedReceiver<Value>,
    ) {
        self.channel = Some((Mutex::new(to_guest), Mutex::new(from_guest)));
    }

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        let program = include_str!("exec_server.py");
        shell
            .write(
                &format!("{PROGRAMS}/codex_exec_server.py"),
                program.as_bytes(),
            )
            .await
    }

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault> {
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"setsid python3 -B "$0/codex_exec_server.py" </dev/null >"$1" 2>&1 &"#,
            PROGRAMS,
            log,
        ]);

        shell.run(&start).await?.succeeded(&start)?;

        Ok(())
    }

    fn save(&self) -> Value {
        Value::Null
    }
}
