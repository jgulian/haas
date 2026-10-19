//! Codex signing its own model calls, for threads whose endpoint is proprietary: its ChatGPT
//! login, one `auth.json` on the host that every tree's microVM gets a copy of, and the only way
//! out of the guest it gets, a proxy to OpenAI's hosts. Start at [`Login`].

use std::{
    io::Write,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

/// The hosts Codex reaches with a ChatGPT login: its Responses API, and the token refresh.
const OPENAI_HOSTS: &[&str] = &["chatgpt.com:443", "auth.openai.com:443"];

/// The most a proxied connection's `CONNECT` request may take, headers included.
const MAX_CONNECT_REQUEST: usize = 8 * 1024;

/// The host's `auth.json`, from a `codex login`, that proprietary threads sign in with.
#[derive(Clone, Debug)]
pub(crate) struct Login {
    pub(crate) auth: PathBuf,
}

/// A proxy for `CONNECT` requests to [`OPENAI_HOSTS`] alone, on localhost. Owns the server,
/// stopped on drop.
pub(super) struct OpenAiProxy {
    address: SocketAddr,
    server: JoinHandle<()>,
}

impl Login {
    /// The login as it stands, for a tree's microVM to start from.
    ///
    /// # Errors
    /// The file can't be read.
    pub(super) fn read(&self) -> Result<String> {
        std::fs::read_to_string(&self.auth).with_context(|| format!("read {}", self.auth.display()))
    }

    /// Replaces the host's login with the guest's copy at `refreshed`, once Codex rewrote it,
    /// as when it refreshes its tokens. A copy that isn't JSON is one Codex is still writing,
    /// and is left for the change that finishes it.
    ///
    /// Known gap: every tree refreshes the one login on its own. Two refreshing at once race,
    /// and the last write wins, which can leave the host with a refresh token the other refresh
    /// already used, logging later trees out.
    ///
    /// # Errors
    /// The host's login can't be replaced.
    pub(super) fn write_back(&self, refreshed: &Path) -> Result<()> {
        let text =
            std::fs::read(refreshed).with_context(|| format!("read {}", refreshed.display()))?;
        if serde_json::from_slice::<Value>(&text).is_err() {
            return Ok(());
        }
        let directory = self.auth.parent().expect("a login file is in a directory");
        let mut staged = tempfile::NamedTempFile::new_in(directory)?;
        staged.write_all(&text)?;
        staged
            .persist(&self.auth)
            .with_context(|| format!("replace {}", self.auth.display()))?;
        Ok(())
    }
}

impl OpenAiProxy {
    /// Starts the proxy on a free port.
    ///
    /// # Errors
    /// No port can be bound.
    pub(super) async fn start() -> Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .context("bind the OpenAI proxy")?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            while let Ok((connection, _)) = listener.accept().await {
                tokio::spawn(async move {
                    if let Err(error) = tunnel(connection).await {
                        tracing::warn!(%error, "a proxied OpenAI connection failed");
                    }
                });
            }
        });
        Ok(Self { address, server })
    }

    pub(super) fn address(&self) -> SocketAddr {
        self.address
    }
}

impl Drop for OpenAiProxy {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Carries one connection whose `CONNECT` request names one of [`OPENAI_HOSTS`] there, and
/// refuses any other. The guest's request is untrusted.
async fn tunnel(mut guest: TcpStream) -> Result<()> {
    let mut request = Vec::new();
    let end = loop {
        let mut buffer = [0; 1024];
        let read = guest.read(&mut buffer).await?;
        anyhow::ensure!(
            read > 0,
            "the guest closed before its CONNECT request ended"
        );
        request.extend_from_slice(&buffer[..read]);
        if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            break end + 4;
        }
        anyhow::ensure!(
            request.len() <= MAX_CONNECT_REQUEST,
            "the guest's CONNECT request is too long"
        );
    };
    let mut headers = [httparse::EMPTY_HEADER; 32];
    let mut parsed = httparse::Request::new(&mut headers);
    parsed.parse(&request[..end])?;
    let target = match (parsed.method, parsed.path) {
        (Some("CONNECT"), Some(target)) if OPENAI_HOSTS.contains(&target) => target.to_owned(),
        _ => {
            guest
                .write_all(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n")
                .await?;
            return Ok(());
        }
    };
    let mut host = TcpStream::connect(&target)
        .await
        .with_context(|| format!("connect to {target}"))?;
    guest
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await?;
    host.write_all(&request[end..]).await?;
    tokio::io::copy_bidirectional(&mut guest, &mut host).await?;
    Ok(())
}
