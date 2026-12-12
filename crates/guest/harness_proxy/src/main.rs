//! `haas-harness-proxy`: takes the HTTP requests programs in the guest send to
//! port [`PORT`] on loopback, passes each over the `harness` channel to the
//! host's harness, and answers it with the harness's answer, whole.
//!
//! The host starts it with `haas-guest-tools start --ready-line http://`: it
//! prints its URL once it listens and its channel is open.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::thread;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, Method, Response, Uri};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use haas_channel::Channel;
use haas_harness_proxy::{GuestAnswer, GuestRequest, PORT};

const CHANNEL_NAME: &str = "harness";

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, PORT))
        .await
        .expect("Nothing else in the guest listens on the proxy's port");
    let proxy = Arc::new(Proxy {
        channel: Channel::open(CHANNEL_NAME),
        unanswered: Mutex::default(),
    });
    let answers = proxy.clone();
    thread::spawn(move || answers.give_answers());
    println!("http://{}:{PORT}", Ipv4Addr::LOCALHOST);

    let app = Router::new().fallback(forward).with_state(proxy);
    axum::serve(listener, app)
        .await
        .expect("The proxy serves until the guest stops");
}

/// The proxy's end of the `harness` channel, and the requests on it the harness
/// hasn't answered.
struct Proxy {
    channel: Channel,
    unanswered: Mutex<Unanswered>,
}

/// The requests the harness hasn't answered, by the ID it answers each under.
#[derive(Default)]
struct Unanswered {
    last_id: u64,
    waiting: HashMap<u64, oneshot::Sender<GuestAnswer>>,
}

impl Proxy {
    /// Sends `request` to the harness, and gives its answer.
    async fn ask(&self, request: GuestRequest) -> GuestAnswer {
        let (answered, answer) = oneshot::channel();
        let id = {
            let mut unanswered = self.unanswered.lock().unwrap();
            unanswered.last_id += 1;
            let id = unanswered.last_id;
            unanswered.waiting.insert(id, answered);
            id
        };
        self.channel.send(&(id, request));

        answer
            .await
            .expect("The proxy gives every answer the harness sends")
    }

    /// Gives each answer the harness sends to the request waiting for it, if
    /// the program that sent it still waits.
    fn give_answers(&self) -> ! {
        loop {
            let (id, answer): (u64, GuestAnswer) = self.channel.receive();
            let answered = self
                .unanswered
                .lock()
                .unwrap()
                .waiting
                .remove(&id)
                .expect("The harness answers only the requests it was sent");
            let _ = answered.send(answer);
        }
    }
}

/// Answers a request with the harness's answer to it.
async fn forward(
    State(proxy): State<Arc<Proxy>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response<Body> {
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    let headers = headers
        .iter()
        .map(|(name, value)| {
            let value = String::from_utf8_lossy(value.as_bytes());
            (name.to_string(), value.into_owned())
        })
        .collect();
    let request = GuestRequest {
        method: method.to_string(),
        path: path.to_owned(),
        headers,
        body: body.to_vec(),
    };
    let answer = proxy.ask(request).await;

    let mut response = Response::builder().status(answer.status);
    for (name, value) in answer.headers {
        response = response.header(name, value);
    }
    response
        .body(Body::from(answer.body))
        .expect("The harness answers with an HTTP status and headers")
}
