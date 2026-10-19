//! Codex's side of a harness microVM: the guest's Codex home, the host endpoints Codex reaches
//! from the guest, and the host's copy of the files HaaS reads back. Codex's model calls and
//! exec-server connections go to guest ports the microVM carries to the host's relays, so the
//! guest holds no credential for either. Start at [`CodexVm::prepare`].

use std::{
    fs::OpenOptions,
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use tempfile::TempDir;

use super::app_server::{self, AppServer};
use crate::harness::firecracker::{GuestCommand, MicroVm, Mirror};

/// Codex's home in the guest.
const CODEX_HOME: &str = "/root/.codex";

/// The guest port carried to the model relay.
const MODEL_PORT: u32 = 2001;

/// The guest port carried to the exec-server.
const EXEC_SERVER_PORT: u32 = 2002;

/// The guest port carried to the proxy that is a proprietary thread's only way out.
const OPENAI_PROXY_PORT: u32 = 2003;

/// Codex's login file in its home.
pub(super) const AUTH_FILE: &str = "auth.json";

/// A harness microVM readied for Codex. Owns the microVM and the host's copy of the guest's Codex
/// home, as far as [`CodexVm::mirror`] follows it.
pub(super) struct CodexVm {
    vm: MicroVm,
    home: TempDir,
    /// Whether Codex signs its own model calls with a login, which then goes in and out.
    signs_in: bool,
}

/// A proprietary tree's way to OpenAI: the `auth.json` Codex signs in with, and the host proxy
/// the guest reaches OpenAI through.
pub(super) struct OpenAiAccess<'a> {
    pub(super) auth: &'a str,
    pub(super) proxy: SocketAddr,
}

impl CodexVm {
    /// Readies `vm` for Codex: its model calls are carried to `model` and its exec-server
    /// connection to `exec_server`, both on the host, and its environments name the latter.
    /// With `openai`, Codex's home also holds the login, and the proxy is carried too.
    ///
    /// # Errors
    /// The guest can't be reached or written.
    pub(super) async fn prepare(
        mut vm: MicroVm,
        model: SocketAddr,
        exec_server: SocketAddr,
        openai: Option<OpenAiAccess<'_>>,
    ) -> Result<Self> {
        vm.forward(MODEL_PORT, model).await?;
        vm.forward(EXEC_SERVER_PORT, exec_server).await?;
        let home = tempfile::Builder::new()
            .prefix("haas-codex-home-")
            .tempdir()
            .context("create the host's copy of Codex's home")?;
        std::fs::create_dir_all(home.path().join("sessions"))?;
        let mut codex = Self {
            vm,
            home,
            signs_in: openai.is_some(),
        };
        let sessions = format!("{CODEX_HOME}/sessions");
        let made = codex
            .vm
            .run(&GuestCommand::new(["mkdir", "-p", &sessions]))
            .await?;
        ensure!(made.exit_code == 0, "create {sessions}: {}", made.stderr);
        let environments = app_server::environments(&format!("ws://127.0.0.1:{EXEC_SERVER_PORT}"));
        codex
            .write_guest("environments.toml", &environments, false)
            .await?;
        let Some(openai) = openai else {
            return Ok(codex);
        };
        codex.vm.forward(OPENAI_PROXY_PORT, openai.proxy).await?;
        codex.write_guest(AUTH_FILE, openai.auth, false).await?;
        Ok(codex)
    }

    /// The base URL of the Responses API Codex in the guest reaches the model relay at.
    pub(super) fn model_url() -> String {
        format!("http://127.0.0.1:{MODEL_PORT}/v1")
    }

    /// The host's copy of the guest's Codex home.
    pub(super) fn home(&self) -> &Path {
        self.home.path()
    }

    /// Where the guest keeps the file at `relative` in Codex's home.
    pub(super) fn guest_path(relative: &Path) -> PathBuf {
        Path::new(CODEX_HOME).join(relative)
    }

    /// Appends `text` to the file at `relative` in Codex's home, in the guest and in the host's
    /// copy, creating it and its directories.
    ///
    /// # Errors
    /// Either file can't be written.
    pub(super) async fn append(&self, relative: &Path, text: &str) -> Result<()> {
        let path = self.home.path().join(relative);
        std::fs::create_dir_all(
            path.parent()
                .expect("a file in Codex's home is in a directory"),
        )?;
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut file| file.write_all(text.as_bytes()))
            .with_context(|| format!("write {}", path.display()))?;
        let relative = relative
            .to_str()
            .expect("HaaS names the files in Codex's home in UTF-8");
        self.write_guest(relative, text, true).await
    }

    /// Follows, from now on, what Codex writes that HaaS reads back: its rollout files, and its
    /// login when it signs in. Apply each change to [`Self::home`].
    ///
    /// # Errors
    /// The guest can't watch its Codex home.
    pub(super) async fn mirror(&self) -> Result<Mirror> {
        let names: &[&str] = match self.signs_in {
            true => &["sessions", AUTH_FILE],
            false => &["sessions"],
        };
        self.vm.mirror(CODEX_HOME, names).await
    }

    /// Starts `codex app-server` in the guest and connects to it. A login's model calls leave
    /// the guest only through the proxy.
    ///
    /// # Errors
    /// Codex can't start, or doesn't answer `initialize`.
    pub(super) async fn start_app_server(&self) -> Result<AppServer> {
        let mut command = GuestCommand::new(["codex", "app-server"]);
        command
            .env
            .insert("CODEX_HOME".to_owned(), CODEX_HOME.to_owned());
        if self.signs_in {
            command.env.insert(
                "HTTPS_PROXY".to_owned(),
                format!("http://127.0.0.1:{OPENAI_PROXY_PORT}"),
            );
        }
        AppServer::connect(self.vm.spawn(&command).await?).await
    }

    /// Stops the microVM at once.
    ///
    /// # Errors
    /// Firecracker can't be stopped.
    pub(super) async fn shutdown(self) -> Result<()> {
        self.vm.shutdown().await
    }

    /// Writes `text` to the guest's file at `relative` in Codex's home, appending with `append`,
    /// creating it and its directories.
    async fn write_guest(&self, relative: &str, text: &str, append: bool) -> Result<()> {
        let script = match append {
            true => r#"mkdir -p "$(dirname "$0")" && cat >> "$0""#,
            false => r#"mkdir -p "$(dirname "$0")" && cat > "$0""#,
        };
        let mut command = GuestCommand::new([
            "sh".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            format!("{CODEX_HOME}/{relative}"),
        ]);
        command.stdin = text.to_owned();
        let written = self.vm.run(&command).await?;
        ensure!(
            written.exit_code == 0,
            "write the guest's {relative}: {}",
            written.stderr
        );
        Ok(())
    }
}
