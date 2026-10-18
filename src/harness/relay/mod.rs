//! Endpoints the harness manager serves to a harness. Each hands what the harness asks for to the
//! endpoint's owner as a [`Call`] and gives the harness the owner's answer. The owner decides what
//! answering means, so the same endpoint serves a test's scripted answers and, through the log,
//! real ones; a call arriving is also the signal that the harness is about to act. `model` relays
//! model calls; harness-specific relays live with their harness. Start at [`Relay::start`].
pub(super) mod model;

use std::{io, net::Ipv4Addr};

use anyhow::{Context, Result};
use axum::Router;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

/// An endpoint on localhost whose handlers [`ask`] its owner. Owns the server, stopped on drop.
pub(super) struct Relay<Request, Answer> {
    url: String,
    /// What the handlers ask through, kept for [`Self::caller`].
    caller: mpsc::Sender<Call<Request, Answer>>,
    calls: mpsc::Receiver<Call<Request, Answer>>,
    server: JoinHandle<io::Result<()>>,
}

/// One thing a harness asked for, waiting for its owner's answer.
pub(super) struct Call<Request, Answer> {
    pub(super) request: Request,
    reply: oneshot::Sender<Answer>,
}

impl<Request: Send + 'static, Answer: Send + 'static> Relay<Request, Answer> {
    /// Serves `router` on a free port, built around the sender its handlers ask through. Its URL
    /// is `<scheme>://<address><path>`.
    ///
    /// # Errors
    /// No port can be bound.
    pub(super) async fn start(
        scheme: &str,
        path: &str,
        router: impl FnOnce(mpsc::Sender<Call<Request, Answer>>) -> Router,
    ) -> Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .context("bind a relay")?;
        let url = format!("{scheme}://{}{path}", listener.local_addr()?);
        let (caller, calls) = mpsc::channel(1);
        let router = router(caller.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        Ok(Self {
            url,
            caller,
            calls,
            server,
        })
    }

    /// Where the harness reaches the endpoint.
    pub(super) fn url(&self) -> &str {
        &self.url
    }

    /// A sender that [`ask`]s the owner as the harness does, so that the owner answers whatever
    /// else needs it alongside the harness's calls.
    pub(super) fn caller(&self) -> mpsc::Sender<Call<Request, Answer>> {
        self.caller.clone()
    }

    /// The next call. Cancel safe.
    ///
    /// # Errors
    /// The server stopped.
    pub(super) async fn next_call(&mut self) -> Result<Call<Request, Answer>> {
        self.calls.recv().await.context("the relay stopped")
    }
}

impl<Request, Answer> Drop for Relay<Request, Answer> {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl<Request, Answer> Call<Request, Answer> {
    pub(super) fn answer(self, answer: Answer) {
        // Fails only once the harness has given up on the call, and then nobody waits for it.
        let _ = self.reply.send(answer);
    }
}

/// Asks the owner of `calls` to answer `request`: `None` once the owner is gone, or dropped the
/// call unanswered.
pub(super) async fn ask<Request, Answer>(
    calls: &mpsc::Sender<Call<Request, Answer>>,
    request: Request,
) -> Option<Answer> {
    let (reply, answer) = oneshot::channel();
    calls.send(Call { request, reply }).await.ok()?;
    answer.await.ok()
}
