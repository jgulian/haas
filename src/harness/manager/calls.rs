//! The model calls of threads whose harness makes them itself ([`ModelCaller::Harness`]). The
//! harness manager holding such a thread's lease sends the session's live call upstream, with the
//! logged request as its body, once the workspace's consistency lets the request be answered, and
//! appends the stream's events as its answer. Uses `contract` and `database`; start at
//! [`HarnessCall`].
//!
//! [`ModelCaller::Harness`]: crate::database::ModelCaller::Harness

#[cfg(test)]
mod tests;

use std::time::Duration;

use anyhow::Result;
use futures_util::future::BoxFuture;
use reqwest::Client;
use serde_json::Value;
use tokio::time::sleep;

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

    /// Send the call once nothing before its request waits for a checkpoint, then let it run
    /// for up to `interval`. A call that finishes appends its answer to the thread's log.
    ///
    /// # Errors
    /// - The database or file store fails. The call ends unanswered, and the session is
    ///   reopened from the log.
    pub(super) async fn progress(
        &mut self,
        lease: &ThreadLease,
        database: &'a Database,
        store: &'a dyn FileStore,
        client: &'a Client,
        interval: Duration,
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
        let Stage::Sending(sending) = &mut self.stage else {
            sleep(interval).await;
            return Ok(());
        };
        tokio::select! {
            sent = sending => {
                self.stage = Stage::Answered;
                sent
            }
            () = sleep(interval) => Ok(()),
        }
    }
}
