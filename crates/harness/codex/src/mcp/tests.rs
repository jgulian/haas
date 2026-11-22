use std::collections::HashMap;

use reqwest::Client;

use super::McpAnswer;
use harness_standard::McpServer;
use network_relay::HttpRequest;

#[tokio::test]
async fn a_get_to_an_mcp_server_is_answered_405_without_forwarding_it() {
    // TODO: we should consider this a feature gap and fix it in the future.

    // Nothing listens on port 1, so forwarding the GET would be answered 502.
    let servers = HashMap::from([(
        "calculator".to_owned(),
        McpServer {
            url: "http://127.0.0.1:1/mcp".to_owned(),
            credentials: None,
        },
    )]);
    let request = HttpRequest {
        id: 1,
        method: "GET".to_owned(),
        path: "/mcp/calculator".to_owned(),
        headers: Vec::new(),
        body: Vec::new(),
    };

    let answer = McpAnswer::fetch(&Client::new(), &servers, request).await;

    assert_eq!(answer.status, 405);
}
