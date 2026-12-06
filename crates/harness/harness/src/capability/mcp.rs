//! Forwards guest MCP requests arriving at [`MCP_PATH`] to the configured remote MCP servers
//! with bearer credentials kept on the host.

use std::collections::HashMap;

use reqwest::{Client, Method};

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

/// Forwards one HTTP request for an MCP server and returns `(status, headers, body)`.
///
/// Answers `GET` with 405 because the server's answer is buffered whole before sending it back.
pub(crate) async fn handle_request(
    client: &Client,
    servers: &HashMap<String, McpServer>,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: Vec<u8>,
) -> (u16, Vec<(String, String)>, Vec<u8>) {
    let refused = |status| (status, Vec::new(), Vec::new());
    let Some(server) = path.strip_prefix(MCP_PATH).and_then(|name| servers.get(name)) else {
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
    let response_headers = HEADERS
        .into_iter()
        .filter_map(|name| {
            let value = response.headers().get(name)?.to_str().ok()?;
            Some((name.to_owned(), value.to_owned()))
        })
        .collect();
    let Ok(response_body) = response.bytes().await else {
        return refused(502);
    };

    (status, response_headers, response_body.into())
}
