use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    path::Path,
    sync::Mutex,
};

use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::{
    io::AsyncReadExt,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

use super::channel::{Channel, ChannelCheckpoint, ChannelState};
use super::stream::Stream;
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::shell::{GuestCommand, GuestShell};
use domain::{DomainDrive, DriveError, Fault, PROGRAMS};
use link::link::ProtocolViolation;

/// What a guest that starts a stream for a channel nothing recorded has done.
const UNRECORDED: ProtocolViolation =
    ProtocolViolation("channel: A stream for an unrecorded channel");

/// The guest's side of the channels: `channel.py`, and what it imports from beside it.
const GUEST_SIDE: [(&str, &str); 3] = [
    ("channel.py", include_str!("channel.py")),
    (
        "link.py",
        include_str!("../../../primitives/link/src/link/link.py"),
    ),
    (
        "splitter.py",
        include_str!("../../../primitives/link/src/splitter/splitter.py"),
    ),
];

/// The host side of every channel to one guest. Each channel has a splitter and a joiner, and a
/// `Link` to the guest, all of its own.
pub struct Channels {
    recorded: Vec<String>,
    /// Each channel's ends for whoever opens it, until it's opened.
    unopened: Mutex<HashMap<String, (CheckpointedSender<Value>, CheckpointedReceiver<Value>)>>,
    /// Where each channel's link takes its streams from, until `connect` routes the guest's
    /// streams to them.
    links: Mutex<Option<HashMap<String, mpsc::Sender<Stream>>>>,
    checkpoints: HashMap<String, mpsc::Sender<ChannelCheckpoint>>,
    paused: Mutex<Vec<oneshot::Sender<()>>>,
    /// The task of each layer.
    layers: Mutex<Vec<JoinHandle<()>>>,
    faults: mpsc::UnboundedSender<Fault>,
    /// Where a layer sends the fault when the guest breaks its protocol.
    ended: mpsc::UnboundedReceiver<Fault>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ChannelsState {
    channels: BTreeMap<String, ChannelState>,
}

impl Channels {
    /// With a channel for each of `recorded`, and every layer of each running. A channel's link
    /// has no stream until `connect`.
    pub fn new(recorded: Vec<String>, state: Option<ChannelsState>) -> Channels {
        let mut saved = state.map(|state| state.channels);
        let (faults, ended) = mpsc::unbounded_channel();
        let mut unopened = HashMap::new();
        let mut links = HashMap::new();
        let mut checkpoints = HashMap::new();
        let mut layers = Vec::new();

        for name in &recorded {
            let state = saved.as_mut().map(|saved| {
                let state = saved.remove(name);
                state.expect("A saved domain has the state of each of its channels")
            });
            let (to_guest, from_guest, channel) = Channel::open(state);
            let (routed, streams) = mpsc::channel(1);
            let (requested, requests) = mpsc::channel(1);

            layers.push(report(channel.run(streams, requests), faults.clone()));
            unopened.insert(name.clone(), (to_guest, from_guest));
            links.insert(name.clone(), routed);
            checkpoints.insert(name.clone(), requested);
        }

        Channels {
            recorded,
            unopened: Mutex::new(unopened),
            links: Mutex::new(Some(links)),
            checkpoints,
            paused: Mutex::new(Vec::new()),
            layers: Mutex::new(layers),
            faults,
            ended,
        }
    }

    pub async fn checkpoint_and_pause(&self) -> Result<ChannelsState, Fault> {
        let mut channels = BTreeMap::new();

        for (name, checkpoints) in &self.checkpoints {
            let (saved, state) = oneshot::channel();
            let (resume, resumed) = oneshot::channel();
            self.paused.lock().unwrap().push(resume);
            let _ = checkpoints.send(ChannelCheckpoint { saved, resumed }).await;
            let state = state
                .await
                .map_err(|_| Fault::Guest("channel: It ended before its checkpoint"))?;
            channels.insert(name.clone(), state);
        }

        Ok(ChannelsState { channels })
    }

    pub fn resume(&self) {
        for resume in self.paused.lock().unwrap().drain(..) {
            let _ = resume.send(());
        }
    }

    /// Gives each stream the guest connects on to its channel's link, as `route` does. It's
    /// called once.
    pub fn connect(&self, streams: mpsc::Receiver<Stream>) {
        let links = self.links.lock().unwrap().take();
        let links = links.expect("The guest's streams are given once");
        let router = report(route(streams, links), self.faults.clone());
        self.layers.lock().unwrap().push(router);
    }

    pub fn setup(drive: &mut dyn DomainDrive) -> Result<(), Fault> {
        for (name, contents) in GUEST_SIDE {
            let written = drive.write(&Path::new(PROGRAMS).join(name), contents.as_bytes());

            match written {
                Ok(()) => {}
                Err(DriveError::NoSpace) => {
                    return Err(Fault::Guest("Archive: It leaves no room for the channels"));
                }
                Err(error) => {
                    panic!("Putting the channels on the drive only fails on a full disk: {error:?}")
                }
            }
        }

        Ok(())
    }

    /// Starts the guest's side of the channels, which `setup` put on the drive. That starts each
    /// channel's program: `<name>.py` in `PROGRAMS`, which its capability's setup put on the drive.
    /// It returns once every program is loaded. `channel.py` says what a program is.
    pub async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), Fault> {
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
    pub fn open(&self, name: &str) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>) {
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

/// Gives each of the guest's `streams` to the link in `links` of the channel it names, until the
/// streams are over or one names a channel that has no link.
///
/// Note: The guest starts a stream with its channel's name: the name's length in four big-endian
/// bytes, then the name. A stream that ends before all of its name is dropped.
async fn route(
    mut streams: mpsc::Receiver<Stream>,
    links: HashMap<String, mpsc::Sender<Stream>>,
) -> Result<(), ProtocolViolation> {
    let longest_name = links.keys().map(String::len).max().unwrap_or(0);

    while let Some(mut stream) = streams.recv().await {
        let mut length = [0; 4];
        if stream.read_exact(&mut length).await.is_err() {
            continue;
        }
        let length = u32::from_be_bytes(length) as usize;
        if length > longest_name {
            return Err(UNRECORDED);
        }
        let mut name = vec![0; length];
        if stream.read_exact(&mut name).await.is_err() {
            continue;
        }

        let link = str::from_utf8(&name).ok().and_then(|name| links.get(name));
        let Some(link) = link else {
            return Err(UNRECORDED);
        };
        // Its link is over if the channel ended.
        let _ = link.send(stream).await;
    }

    Ok(())
}

/// Runs `work`, and if the guest broke its protocol, sends `faults` that as the guest's fault.
fn report(
    work: impl Future<Output = Result<(), ProtocolViolation>> + Send + 'static,
    faults: mpsc::UnboundedSender<Fault>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(ProtocolViolation(broken)) = work.await {
            // The channels may be gone.
            let _ = faults.send(Fault::Guest(broken));
        }
    })
}
