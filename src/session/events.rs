use std::time::Duration;

use crate::{
    database::{EventCursor, Session, Thread},
    harness::{EventBatch, EventDecoder, EventStream},
};
use anyhow::{Context, Result};
use tokio::{sync::mpsc, time::sleep};

pub(super) fn listen(
    thread: Thread,
    mut session: Session,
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

                let events = thread.events(cursor, 100).await?;
                if events.is_empty() {
                    session.refresh().await?;
                    if session.record().closed {
                        return Ok(());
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
