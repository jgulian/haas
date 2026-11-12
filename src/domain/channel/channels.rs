use std::{collections::HashMap, future::Future, sync::Mutex};

use rmpv::Value;
use tokio::{sync::mpsc, task::JoinHandle};

use super::{
    link::Link,
    splitter::{join, split},
    stream::Stream,
};
use crate::{
    domain::{
        Fault, PROGRAMS,
        shell::{GuestCommand, GuestShell},
    },
    util::{
        bridge::Bridge,
        checkpoint_queue::{self, CheckpointedReceiver, CheckpointedSender},
        mux::{Demux, Mux},
    },
};

/// How many messages or packets wait between two layers, each way.
const BETWEEN_LAYERS: usize = 8;

/// The guest's side of the channels: `channel.py`, and what it imports from beside it.
const GUEST_SIDE: [(&str, &str); 5] = [
    ("channel.py", include_str!("channel.py")),
    ("link.py", include_str!("link.py")),
    ("splitter.py", include_str!("splitter.py")),
    ("bridge.py", include_str!("../../util/bridge/bridge.py")),
    ("mux.py", include_str!("../../util/mux/mux.py")),
];

/// The host side of every channel to one guest. Each channel has a `Bridge`, and all of them
/// share a `Mux` and a `Demux`, a splitter and a joiner, and the one `Link` to the guest.
pub(crate) struct Channels {
    recorded: Vec<String>,
    /// Each channel's ends for whoever opens it, until it's opened.
    unopened: Mutex<HashMap<String, (CheckpointedSender<Value>, CheckpointedReceiver<Value>)>>,
    /// The link, until `connect` gives it the guest's streams.
    link: Mutex<Option<Link<Stream>>>,
    /// The task of each layer.
    layers: Mutex<Vec<JoinHandle<()>>>,
    faults: mpsc::UnboundedSender<Fault>,
    /// Where a layer sends the fault when the guest breaks its protocol.
    ended: mpsc::UnboundedReceiver<Fault>,
}

impl Channels {
    /// With a channel for each of `recorded`, and every layer but the link running.
    pub(crate) fn new(recorded: Vec<String>) -> Channels {
        let (faults, ended) = mpsc::unbounded_channel();
        let (to_splitter, from_mux) = mpsc::channel(BETWEEN_LAYERS);
        let (to_link, from_splitter) = mpsc::channel(BETWEEN_LAYERS);
        let (to_joiner, from_link) = mpsc::channel(BETWEEN_LAYERS);
        let (to_demux, from_joiner) = mpsc::channel(BETWEEN_LAYERS);
        let mut mux = Mux::new(to_splitter);
        let mut demux = Demux::new(from_joiner);
        let mut unopened = HashMap::new();
        let mut layers = Vec::new();

        for name in &recorded {
            let (to_guest, outgoing) = checkpoint_queue::channel();
            let (incoming, from_guest) = checkpoint_queue::channel();
            let (to_mux, from_bridge) = mpsc::channel(BETWEEN_LAYERS);
            let (to_bridge, from_demux) = mpsc::channel(BETWEEN_LAYERS);
            mux.add(name, from_bridge);
            demux.add(name, to_bridge);
            let mut bridge = Bridge::new(outgoing, to_mux, from_demux, incoming);
            layers.push(tokio::spawn(async move { bridge.run().await }));
            unopened.insert(name.clone(), (to_guest, from_guest));
        }
        layers.push(tokio::spawn(async move { mux.run().await }));
        layers.push(tokio::spawn(async move { demux.run().await }));
        layers.push(tokio::spawn(split(from_mux, to_link)));
        layers.push(report(join(from_link, to_demux), faults.clone()));

        Channels {
            recorded,
            unopened: Mutex::new(unopened),
            link: Mutex::new(Some(Link::new(from_splitter, to_joiner))),
            layers: Mutex::new(layers),
            faults,
            ended,
        }
    }

    /// Starts the link, on the streams the guest connects on. It's called once.
    pub(crate) fn connect(&self, streams: mpsc::Receiver<Stream>) {
        let link = self.link.lock().unwrap().take();
        let link = link.expect("The guest's streams are given once");
        let link = report(link.run(streams), self.faults.clone());
        self.layers.lock().unwrap().push(link);
    }

    /// Puts the guest's side of the channels in the guest and starts it, which starts each
    /// channel's program: `<name>.py` in `PROGRAMS`, which its capability's setup put on the drive.
    /// It returns once every program is loaded. `channel.py` says what a program is.
    pub(crate) async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), Fault> {
        for (name, contents) in GUEST_SIDE {
            shell
                .write(&format!("{PROGRAMS}/{name}"), contents.as_bytes())
                .await?;
        }

        let mut start = vec![
            "sh",
            "-c",
            r#"log="$1"; shift; python3 -B "$0/channel.py" "$@" </dev/null >"$log" 2>&1"#,
            PROGRAMS,
            log,
        ];
        start.extend(self.recorded.iter().map(String::as_str));
        let start = GuestCommand::new(&start);
        shell.run(&start).await?.succeeded()?;

        Ok(())
    }

    /// Once per name. A message on the sender reaches the guest once, even across reconnects,
    /// and the receiver has the guest's messages in order. A channel that ended drops what's sent
    /// on it, and `ended` says why.
    pub(crate) fn open(
        &self,
        name: &str,
    ) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>) {
        self.unopened
            .lock()
            .unwrap()
            .remove(name)
            .unwrap_or_else(|| panic!("Channel {name:?} is recorded, and opened once"))
    }

    pub(crate) async fn ended(&mut self) -> Fault {
        self.ended
            .recv()
            .await
            .expect("The channels keep a sender of their own")
    }
}

impl Drop for Channels {
    fn drop(&mut self) {
        for layer in self.layers.get_mut().unwrap().iter() {
            layer.abort();
        }
    }
}

/// Runs `work`, and sends its fault to `faults` if it has one.
fn report(
    work: impl Future<Output = Result<(), Fault>> + Send + 'static,
    faults: mpsc::UnboundedSender<Fault>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(fault) = work.await {
            // The channels may be gone.
            let _ = faults.send(fault);
        }
    })
}
