//! Forwards guest MCP requests arriving at [`MCP_PATH`] to the configured
//! remote MCP servers with bearer credentials kept on the host.

use std::collections::HashMap;

use reqwest::{Client, Method};

use super::guest_request::GuestAnswer;
use crate::McpServer;

pub const MCP_PATH: &str = "/mcp/";

/// Headers that cross between the guest and an MCP server, either way.
const HEADERS: [&str; 5] = [
    "accept",
    "content-type",
    "last-event-id",
    "mcp-protocol-version",
    "mcp-session-id",
];

/// Forwards one HTTP request for an MCP server and answers it with the server's
/// answer.
///
/// Answers `GET` with 405 because the server's answer is buffered whole before
/// sending it back.
pub(crate) async fn handle_request(
    client: &Client,
    servers: &HashMap<String, McpServer>,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: Vec<u8>,
) -> GuestAnswer {
    let refused = |status| GuestAnswer {
        status,
        headers: Vec::new(),
        body: Vec::new(),
    };
    let Some(server) = path
        .strip_prefix(MCP_PATH)
        .and_then(|name| servers.get(name))
    else {
        return refused(404);
    };
    if method == "GET" {
        return refused(405);
    }
    let Ok(method) = Method::from_bytes(method.as_bytes()) else {
        return refused(400);
    };

    let mut forwarded = client.request(method, &server.url);
    for (name, value) in headers {
        if HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
            forwarded = forwarded.header(name, value);
        }
    }
    if let Some(credentials) = &server.credentials {
        forwarded = forwarded.bearer_auth(credentials);
    }

    let Ok(response) = forwarded.body(body).send().await else {
        return refused(502);
    };
    let status = response.status().as_u16();
    let headers = HEADERS
        .into_iter()
        .filter_map(|name| {
            let value = response.headers().get(name)?.to_str().ok()?;
            Some((name.to_owned(), value.to_owned()))
        })
        .collect();
    let Ok(body) = response.bytes().await else {
        return refused(502);
    };

    GuestAnswer {
        status,
        headers,
        body: body.into(),
    }
}
