use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
};

use serde_json::Value;
use socket2::Socket;
use tokio::{sync::mpsc, task::JoinHandle};

use super::{
    checkpointed_spsc::{self, CheckpointedReceiver, CheckpointedSender},
    link::{Link, Reader},
    router::route,
};
use crate::domain::{GuestFault, GuestShell, PROGRAMS};

/// The host side of every channel to one guest.
pub(crate) struct Channels {
    recorded: Vec<String>,
    /// One `Link` task per channel, and the task routing connections to them.
    routes: Mutex<Vec<JoinHandle<()>>>,
    /// Where the router hands each channel's connections.
    links: Arc<Mutex<HashMap<String, mpsc::Sender<Reader>>>>,
    faults: mpsc::UnboundedSender<GuestFault>,
    /// Where a link or the router sends the fault when the guest breaks the protocol.
    ended: mpsc::UnboundedReceiver<GuestFault>,
}

impl Channels {
    pub(crate) async fn install(shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        let channel = include_str!("channel.py");
        shell
            .write(&format!("{PROGRAMS}/channel.py"), channel.as_bytes())
            .await
    }

    /// With no channels yet. Each one starts when it's opened.
    pub(crate) fn new(recorded: Vec<String>) -> Channels {
        let (faults, ended) = mpsc::unbounded_channel();

        Channels {
            recorded,
            routes: Mutex::new(Vec::new()),
            links: Arc::new(Mutex::new(HashMap::new())),
            faults,
            ended,
        }
    }

    pub(crate) fn route(&self, connections: mpsc::Receiver<Socket>) {
        let router = report(route(connections, self.links.clone()), self.faults.clone());
        self.routes.lock().unwrap().push(router);
    }

    /// Once per name, before the guest opens it. A message on the sender reaches the guest once,
    /// even across reconnects, and the receiver has the guest's messages in order. A channel that
    /// ended drops what's sent on it, and `ended` says why.
    pub(crate) fn open(
        &self,
        name: &str,
    ) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>) {
        assert!(
            self.recorded.iter().any(|recorded| recorded == name),
            "Channel {name:?} is one a capability recorded"
        );
        let (sockets, sockets_in) = mpsc::channel(1);
        let (to_guest, outgoing) = checkpointed_spsc::channel();
        let (incoming, from_guest) = checkpointed_spsc::channel();
        let earlier = self.links.lock().unwrap().insert(name.to_owned(), sockets);
        assert!(earlier.is_none(), "Channel {name:?} is opened once");
        let link = Link::new(name.to_owned(), outgoing, incoming);
        let task = report(link.run(sockets_in), self.faults.clone());
        self.routes.lock().unwrap().push(task);

        (to_guest, from_guest)
    }

    pub(crate) async fn ended(&mut self) -> GuestFault {
        self.ended
            .recv()
            .await
            .expect("The channels keep a sender of their own")
    }
}

impl Drop for Channels {
    fn drop(&mut self) {
        for route in self.routes.get_mut().unwrap().iter() {
            route.abort();
        }
    }
}

/// Runs `work`, and sends its fault to `faults` if it has one.
fn report(
    work: impl Future<Output = Result<(), GuestFault>> + Send + 'static,
    faults: mpsc::UnboundedSender<GuestFault>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(fault) = work.await {
            // The channels may be gone.
            let _ = faults.send(fault);
        }
    })
}
