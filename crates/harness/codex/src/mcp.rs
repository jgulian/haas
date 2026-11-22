//! Codex reaches each MCP server through the relay, at [`PATH`] followed by the server's name, and
//! the host forwards its requests to the server with the server's credentials, so they never enter
//! the VM.

#[cfg(test)]
mod tests;

use std::collections::HashMap;

use reqwest::{Client, Method};

use harness_standard::McpServer;
use network_relay::{HttpRequest, NetworkRelay};

pub(super) const PATH: &str = "/mcp/";

/// The headers that cross between Codex and a server, either way. The rest are about one hop.
const HEADERS: [&str; 5] = [
    "accept",
    "content-type",
    "last-event-id",
    "mcp-protocol-version",
    "mcp-session-id",
];

/// A server's whole answer to one of Codex's requests.
pub(super) struct McpAnswer {
    request: u64,
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl McpAnswer {
    pub(super) fn fetch(
        client: &Client,
        servers: &HashMap<String, McpServer>,
        request: HttpRequest,
    ) -> impl Future<Output = McpAnswer> + use<> {
        let server = request
            .path
            .strip_prefix(PATH)
            .and_then(|name| servers.get(name))
            .cloned();

        McpAnswer::forward(client.clone(), server, request)
    }

    /// The server's answer is read whole before Codex gets any of it, so a GET, which asks the
    /// server for a stream it may never end, is answered 405 instead, which Codex hears as the
    /// server having no stream.
    async fn forward(client: Client, server: Option<McpServer>, request: HttpRequest) -> McpAnswer {
        let refused = |status| McpAnswer {
            request: request.id,
            status,
            headers: Vec::new(),
            body: Vec::new(),
        };
        let Some(server) = server else {
            return refused(404);
        };
        if request.method == "GET" {
            return refused(405);
        }
        let Ok(method) = Method::from_bytes(request.method.as_bytes()) else {
            return refused(400);
        };
        let mut forwarded = client.request(method, &server.url);
        for (name, value) in &request.headers {
            if HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
                forwarded = forwarded.header(name, value);
            }
        }
        if let Some(credentials) = &server.credentials {
            forwarded = forwarded.bearer_auth(credentials);
        }
        let Ok(response) = forwarded.body(request.body).send().await else {
            return refused(502);
        };
        let status = response.status().as_u16();
        let headers = HEADERS
            .into_iter()
            .filter_map(|name| {
                let value = response.headers().get(name)?.to_str().ok()?;
                Some((name, value.to_owned()))
            })
            .collect();
        let Ok(body) = response.bytes().await else {
            return refused(502);
        };

        McpAnswer {
            request: request.id,
            status,
            headers,
            body: body.into(),
        }
    }

    pub(super) fn send(&self, relay: &NetworkRelay) {
        let headers: Vec<(&str, &str)> = self
            .headers
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();

        relay.respond(self.request, self.status, &headers);
        relay.body(self.request, &self.body);
        relay.end(self.request);
    }
}
