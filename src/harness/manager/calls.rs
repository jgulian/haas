//! The model calls of threads whose harness makes them itself ([`ModelCaller::Harness`]). The
//! harness manager holding such a thread's lease sends the session's live call upstream, with the
//! logged request as its body, once the workspace's consistency lets the request be answered, and
//! appends the stream's events as its answer. Uses `contract` and `database`; start at
//! [`HarnessCall`].
//!
//! [`ModelCaller::Harness`]: crate::database::ModelCaller::Harness

#[cfg(test)]
mod tests;

use std::future::pending;

use anyhow::Result;
use futures_util::future::BoxFuture;
use reqwest::Client;
use serde_json::Value;

use super::images::LogImages;
use crate::{
    database::{Database, EventId, Target, ThreadLease},
    file_store::FileStore,
    harness::contract::{NativeCall, Response},
};

/// One model request a harness sends itself, from the moment its session holds the runtime's
/// live call until its answer is in the log. Dropping it cancels a call in flight.
pub(super) struct HarnessCall<'a> {
    request: EventId,
    stage: Stage<'a>,
}

enum Stage<'a> {
    /// The request waits for a checkpoint, or nobody has checked yet.
    Held {
        call: NativeCall,
        body: Value,
    },
    Sending(BoxFuture<'a, Result<()>>),
    /// The answer is in the log, or the request no longer took one.
    Answered,
}

impl<'a> HarnessCall<'a> {
    /// The call `call` for the logged model request `request`, whose body is `body`.
    pub(super) fn new(request: EventId, call: NativeCall, body: Value) -> Self {
        Self {
            request,
            stage: Stage::Held { call, body },
        }
    }

    pub(super) fn request(&self) -> EventId {
        self.request
    }

    /// Starts sending the call if it is held and nothing before its request waits for a
    /// checkpoint any more; [`HarnessCall::answered`] runs it.
    ///
    /// # Errors
    /// - The database fails.
    pub(super) async fn start(
        &mut self,
        lease: &ThreadLease,
        database: &'a Database,
        store: &'a dyn FileStore,
        client: &'a Client,
    ) -> Result<()> {
        if let Stage::Held { .. } = self.stage
            && !lease
                .waits_for_checkpoint(Target::Model, Some(self.request))
                .await?
        {
            let Stage::Held { call, body } = std::mem::replace(&mut self.stage, Stage::Answered)
            else {
                unreachable!("the call was just seen held");
            };
            let thread = lease.thread().id;
            let request = self.request;
            self.stage = Stage::Sending(Box::pin(async move {
                let mut body = body;
                LogImages::attach(store, &mut body).await?;
                let events = call.send(client, &body).await;
                let answer = serde_json::to_value(Response::Model { events })?;
                // A rollback or a dead thread leaves nothing to answer, which is fine.
                database
                    .append_response(thread, Some(request), &answer)
                    .await?;
                Ok(())
            }));
        }

        Ok(())
    }

    /// Runs a call [`HarnessCall::start`] started until its answer is in the thread's log, and
    /// never returns for a call that isn't sending. Dropping it pauses the call, which the next
    /// wait goes on with.
    ///
    /// # Errors
    /// - The database or file store fails. The call ends unanswered, and the session is
    ///   reopened from the log.
    pub(super) async fn answered(&mut self) -> Result<()> {
        let Stage::Sending(sending) = &mut self.stage else {
            return pending().await;
        };
        let sent = sending.await;
        self.stage = Stage::Answered;

        sent
    }
}
