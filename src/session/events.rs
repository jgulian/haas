use std::time::Duration;

use crate::{
    database::{EventCursor, Session, Thread},
    harness::{EventBatch, EventStream},
};
use anyhow::Result;
use tokio::{sync::mpsc, time::sleep};

pub(super) fn listen(thread: Thread, mut session: Session, after: EventCursor) -> EventStream {
    let (sender, receiver) = mpsc::channel(64);

    tokio::spawn(async move {
        let result: Result<()> = async {
            let mut cursor = after;

            loop {
                if sender.is_closed() {
                    return Ok(());
                }

                let records = thread.events(cursor, 100).await?;
                if records.is_empty() {
                    session.refresh().await?;
                    if session.record().closed {
                        return Ok(());
                    }
                    sleep(Duration::from_millis(50)).await;
                    continue;
                }

                for record in records {
                    cursor = record.cursor;
                    let Some(event) = record.event else {
                        continue;
                    };

                    let batch = EventBatch {
                        cursor,
                        events: vec![event],
                    };
                    if sender.send(Ok(batch)).await.is_err() {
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
