use anyhow::{Context, Result, ensure};
use bytes::{Buf, Bytes};
use reqwest::{Response, StatusCode, header::CONTENT_TYPE};

// Bound incomplete lines and event data so a missing delimiter cannot grow forever.
const MAX_EVENT_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct SseReader {
    response: Response,
    chunk: Bytes,
    parser: Parser,
}

impl SseReader {
    pub(super) fn new(response: Response) -> Result<Self> {
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        ensure!(
            response.status() == StatusCode::OK,
            "Expected SSE status 200"
        );
        ensure!(
            content_type
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case("text/event-stream"),
            "Expected text/event-stream, got {content_type:?}"
        );

        Ok(Self {
            response,
            chunk: Bytes::new(),
            parser: Parser::default(),
        })
    }

    pub(super) async fn next(&mut self) -> Result<String> {
        loop {
            while self.chunk.has_remaining() {
                if let Some(data) = self.parser.push(self.chunk.get_u8())? {
                    return Ok(data);
                }
            }

            // EOF never dispatches unfinished data; callers must see the disconnect.
            // Keep unconsumed bytes in self so cancellation cannot lose part of a chunk.
            self.chunk = self
                .response
                .chunk()
                .await?
                .context("OpenCode event stream disconnected")?;
        }
    }
}

#[derive(Default)]
struct Parser {
    line: Vec<u8>,
    data: String,
    skip_lf: bool,
    started: bool,
}

impl Parser {
    fn push(&mut self, byte: u8) -> Result<Option<String>> {
        // Treat CRLF as one line ending, even across chunks. Bare CR and LF also work.
        if std::mem::take(&mut self.skip_lf) && byte == b'\n' {
            return Ok(None);
        }

        if byte != b'\r' && byte != b'\n' {
            ensure!(
                self.line.len() + self.data.len() < MAX_EVENT_BYTES,
                "SSE event exceeds {MAX_EVENT_BYTES} bytes"
            );
            self.line.push(byte);
            return Ok(None);
        }

        self.skip_lf = byte == b'\r';
        let line = String::from_utf8_lossy(&self.line);
        let line = if !std::mem::replace(&mut self.started, true) {
            line.strip_prefix('\u{feff}').unwrap_or(&line)
        } else {
            &line
        };

        // OpenCode carries its event type inside JSON. Only SSE data is needed;
        // comments, event names, IDs, retry hints, and unknown fields are ignored.
        let event = if line.is_empty() {
            if self.data.is_empty() {
                None
            } else {
                self.data.pop();
                Some(std::mem::take(&mut self.data))
            }
        } else {
            let (field, value) = line.split_once(':').unwrap_or((line, ""));
            if field == "data" {
                let value = value.strip_prefix(' ').unwrap_or(value);
                ensure!(
                    self.data.len() + value.len() < MAX_EVENT_BYTES,
                    "SSE event exceeds {MAX_EVENT_BYTES} bytes"
                );
                self.data.push_str(value);
                self.data.push('\n');
            }
            None
        };
        self.line.clear();

        Ok(event)
    }
}

#[cfg(test)]
#[path = "../../../tests/autogen/sse.rs"]
mod tests;
