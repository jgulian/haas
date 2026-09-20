use anyhow::{Result, ensure};
use futures_util::{Stream, stream};

pub(crate) struct Event {
    pub(crate) event: String,
    pub(crate) id: String,
    pub(crate) data: String,
}

// Inspect the LF-delimited SSE wire format emitted by our Axum endpoints,
// including event names and replay IDs that OpenCode's data-only reader ignores.
pub(crate) fn events(response: reqwest::Response) -> impl Stream<Item = Result<Event>> {
    stream::try_unfold(
        (response, Vec::new()),
        |(mut response, mut buffer)| async move {
            loop {
                if let Some(end) = buffer.windows(2).position(|bytes| bytes == b"\n\n") {
                    let frame = buffer.drain(..end + 2).collect::<Vec<_>>();
                    let frame = std::str::from_utf8(&frame)?;
                    let mut event = Event {
                        event: "message".into(),
                        id: String::new(),
                        data: String::new(),
                    };
                    let mut has_data = false;

                    for line in frame.lines() {
                        let (field, value) = line.split_once(':').unwrap_or((line, ""));
                        let value = value.strip_prefix(' ').unwrap_or(value);
                        match field {
                            "event" => event.event = value.into(),
                            "id" => event.id = value.into(),
                            "data" => {
                                has_data = true;
                                event.data.push_str(value);
                                event.data.push('\n');
                            }
                            _ => {}
                        }
                    }

                    if has_data {
                        event.data.pop();
                        return Ok(Some((event, (response, buffer))));
                    }
                } else {
                    let Some(chunk) = response.chunk().await? else {
                        ensure!(buffer.is_empty(), "Incomplete SSE frame at EOF");
                        return Ok(None);
                    };
                    buffer.extend_from_slice(&chunk);
                    ensure!(
                        buffer.len() <= 16 * 1024 * 1024,
                        "SSE test buffer exceeded limit"
                    );
                }
            }
        },
    )
}
