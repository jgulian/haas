use std::time::Duration;

use crate::{
    database::{Thread, ThreadStatus},
    harness::manager::{EventBatch, EventCursor, EventDecoder, EventStream, RawEventStream},
};
use anyhow::{Context, Result, anyhow};
use tokio::{sync::mpsc, time::sleep};

/// Only committed events are visible through the database listener.
pub(super) async fn persist(thread: Thread, mut events: RawEventStream) -> Result<()> {
    let result: Result<()> = async {
        while let Some(event) = events.recv().await {
            thread.append_events(vec![event?]).await?;
        }

        Ok(())
    }
    .await;

    let status = if result.is_ok() {
        ThreadStatus::Inactive
    } else {
        ThreadStatus::Failed
    };
    thread.set_status(status).await?;

    result
}

pub(super) fn listen(
    thread: Thread,
    after: EventCursor,
    mut decoder: Box<dyn EventDecoder>,
) -> EventStream {
    let (sender, receiver) = mpsc::channel(64);

    tokio::spawn(async move {
        let result: Result<()> = async {
            // Replay the prefix to restore state (part kinds, open steps, and turn status).
            let mut cursor = 0;

            loop {
                if sender.is_closed() {
                    return Ok(());
                }

                // Read status before the page: a terminal status means ingestion has finished.
                let status = thread.record().await?.context("Thread not found")?.status;
                let events = thread.events(cursor, 100).await?;

                if events.is_empty() {
                    match status {
                        ThreadStatus::Inactive => return Ok(()),
                        ThreadStatus::Failed => {
                            return Err(anyhow!("Thread event ingestion failed"));
                        }
                        ThreadStatus::Active => {}
                    }

                    sleep(Duration::from_millis(50)).await;
                    continue;
                }

                for event in events {
                    let converted = decoder
                        .decode(&event.data)
                        .with_context(|| format!("Convert raw event at cursor {}", event.cursor))?;
                    cursor = event.cursor;
                    if cursor <= after {
                        continue;
                    }

                    if sender
                        .send(Ok(EventBatch {
                            cursor: event.cursor,
                            events: converted,
                        }))
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                }
            }
        }
        .await;

        if let Err(error) = result {
            let _ = sender.send(Err(error)).await;
        }
    });

    receiver
}
