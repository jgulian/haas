//! QEMU's control protocol: the handshake, typed commands, matching replies, and the events
//! between them.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use serde::{
    Deserialize, Serialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{Mutex, broadcast, oneshot},
};

use super::save::QemuVersion;
use crate::domain::{DomainFault, Fault, GuestFault};

/// QEMU's control protocol: commands, replies and events.
pub(super) struct Qmp {
    /// Our end of a socket pair QEMU got as an fd.
    writer: Mutex<OwnedWriteHalf>,
    /// Replies by request ID.
    pending: Arc<Mutex<Pending>>,
    /// Each subscribe starts from this one. Only the reader sends, so it closes when QEMU
    /// closes the socket.
    events: broadcast::Receiver<QmpEvent>,
    next_id: AtomicU64,
}

/// Where each command waiting for its reply gets it.
type Pending = HashMap<u64, oneshot::Sender<Value>>;

impl Qmp {
    /// Waits for the greeting.
    pub(super) async fn start(socket: UnixStream) -> Result<(Qmp, QemuVersion), Fault> {
        let (reader, writer) = socket.into_split();
        let mut lines = BufReader::new(reader).lines();
        let greeting = next_message(&mut lines)
            .await
            .ok_or_else(|| Fault::Guest(GuestFault("Exited: its QMP socket closed".into())))?;
        let version = serde_json::from_value(greeting["QMP"]["version"]["qemu"].clone())
            .expect("QEMU's greeting names its version");

        let (sender, events) = broadcast::channel(EVENTS);
        let qmp = Qmp {
            writer: Mutex::new(writer),
            pending: Arc::default(),
            events,
            next_id: AtomicU64::new(0),
        };
        tokio::spawn(read(lines, qmp.pending.clone(), sender));
        qmp.execute(QmpCapabilities {}).await?;

        Ok((qmp, version))
    }

    pub(super) async fn execute<C: QmpCommand>(&self, command: C) -> Result<C::Reply, Fault> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (replied, reply) = oneshot::channel();
        self.pending.lock().await.insert(id, replied);

        let mut line = json!({ "execute": C::NAME, "arguments": command, "id": id }).to_string();
        line.push('\n');
        let mut writer = self.writer.lock().await;
        writer
            .write_all(line.as_bytes())
            .await
            .map_err(|_| Fault::Guest(GuestFault("Exited: its QMP socket closed".into())))?;
        drop(writer);

        let reply = reply
            .await
            .map_err(|_| Fault::Guest(GuestFault("Exited: its QMP socket closed".into())))?;
        if let Some(error) = reply.get("error") {
            return Err(Fault::Haas(DomainFault(format!(
                "QMP {}: The command failed: {error}",
                C::NAME
            ))));
        }

        Ok(serde_json::from_value(reply["return"].clone())
            .expect("QEMU's reply is what the command returns"))
    }

    /// The events from now on. Subscribe before the command whose event is awaited.
    pub(super) fn subscribe(&self) -> QmpEvents {
        QmpEvents {
            events: self.events.resubscribe(),
        }
    }
}

/// How many events a slow subscriber can fall behind by.
const EVENTS: usize = 64;

/// Hands each reply to its command and each event to the subscribers, until QEMU closes the
/// socket. Then every command still waiting fails.
async fn read(
    mut lines: Lines<BufReader<OwnedReadHalf>>,
    pending: Arc<Mutex<Pending>>,
    events: broadcast::Sender<QmpEvent>,
) {
    while let Some(message) = next_message(&mut lines).await {
        match message.get("id") {
            Some(id) => {
                let id = id.as_u64().expect("A reply carries the ID we sent");
                let replied = pending
                    .lock()
                    .await
                    .remove(&id)
                    .expect("A reply answers a command that's waiting");
                // The command may have stopped waiting.
                let _ = replied.send(message);
            }
            None => {
                let event =
                    serde_json::from_value(message).expect("Every other message is an event");
                // No subscriber may be listening.
                let _ = events.send(event);
            }
        }
    }

    pending.lock().await.clear();
}

/// The next message from QEMU, or `None` once it closes the socket.
async fn next_message(lines: &mut Lines<BufReader<OwnedReadHalf>>) -> Option<Value> {
    let line = lines.next_line().await.ok().flatten()?;

    Some(serde_json::from_str(&line).expect("QEMU sends JSON"))
}

/// A QMP command, and the reply it gets.
pub(super) trait QmpCommand: Serialize {
    const NAME: &'static str;
    type Reply: DeserializeOwned;
}

/// Ends the handshake, so QEMU takes other commands.
#[derive(Serialize)]
struct QmpCapabilities {}

impl QmpCommand for QmpCapabilities {
    const NAME: &'static str = "qmp_capabilities";
    type Reply = IgnoredAny;
}

/// Asks whether the VM runs.
#[derive(Serialize)]
pub(super) struct QueryStatus {}

impl QmpCommand for QueryStatus {
    const NAME: &'static str = "query-status";
    type Reply = Status;
}

/// The VM's run state, like `running` or `paused`.
#[derive(Deserialize)]
pub(super) struct Status {
    pub(super) status: String,
}

/// Pauses the guest's CPUs, once QEMU has flushed the disks.
#[derive(Serialize)]
pub(super) struct Stop {}

impl QmpCommand for Stop {
    const NAME: &'static str = "stop";
    type Reply = IgnoredAny;
}

/// Runs the guest's CPUs again.
#[derive(Serialize)]
pub(super) struct Cont {}

impl QmpCommand for Cont {
    const NAME: &'static str = "cont";
    type Reply = IgnoredAny;
}

#[derive(Serialize)]
pub(super) struct Quit {}

impl QmpCommand for Quit {
    const NAME: &'static str = "quit";
    type Reply = IgnoredAny;
}

/// Starts tracking what the guest writes to `node`.
#[derive(Serialize)]
pub(super) struct BlockDirtyBitmapAdd<'a> {
    pub(super) node: &'a str,
    pub(super) name: &'a str,
}

impl QmpCommand for BlockDirtyBitmapAdd<'_> {
    const NAME: &'static str = "block-dirty-bitmap-add";
    type Reply = IgnoredAny;
}

#[derive(Serialize)]
pub(super) struct BlockDirtyBitmapClear<'a> {
    pub(super) node: &'a str,
    pub(super) name: &'a str,
}

impl QmpCommand for BlockDirtyBitmapClear<'_> {
    const NAME: &'static str = "block-dirty-bitmap-clear";
    type Reply = IgnoredAny;
}

/// Opens an image file as a node a backup can write to.
#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct BlockdevAdd<'a> {
    pub(super) driver: &'a str,
    pub(super) node_name: &'a str,
    pub(super) file: BlockdevFile,
}

impl QmpCommand for BlockdevAdd<'_> {
    const NAME: &'static str = "blockdev-add";
    type Reply = IgnoredAny;
}

#[derive(Serialize)]
pub(super) struct BlockdevFile {
    pub(super) driver: &'static str,
    pub(super) filename: PathBuf,
}

/// Copies what `bitmap` marks on `device` into `target`, as job `job_id`.
#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct BlockdevBackup<'a> {
    pub(super) job_id: &'a str,
    pub(super) device: &'a str,
    pub(super) target: &'a str,
    pub(super) sync: &'a str,
    pub(super) bitmap: &'a str,
    pub(super) bitmap_mode: &'a str,
}

impl QmpCommand for BlockdevBackup<'_> {
    const NAME: &'static str = "blockdev-backup";
    type Reply = IgnoredAny;
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct BlockdevDel<'a> {
    pub(super) node_name: &'a str,
}

impl QmpCommand for BlockdevDel<'_> {
    const NAME: &'static str = "blockdev-del";
    type Reply = IgnoredAny;
}

#[derive(Serialize)]
pub(super) struct MigrateSetCapabilities {
    pub(super) capabilities: [Capability; 2],
}

#[derive(Serialize)]
pub(super) struct Capability {
    pub(super) capability: &'static str,
    pub(super) state: bool,
}

impl QmpCommand for MigrateSetCapabilities {
    const NAME: &'static str = "migrate-set-capabilities";
    type Reply = IgnoredAny;
}

#[derive(Serialize)]
pub(super) struct MigrateIncoming {
    pub(super) uri: String,
}

impl QmpCommand for MigrateIncoming {
    const NAME: &'static str = "migrate-incoming";
    type Reply = IgnoredAny;
}

#[derive(Serialize)]
pub(super) struct Migrate {
    pub(super) uri: String,
}

impl QmpCommand for Migrate {
    const NAME: &'static str = "migrate";
    type Reply = IgnoredAny;
}

/// An event QEMU sends between replies.
#[derive(Clone, Debug, Deserialize)]
pub(super) struct QmpEvent {
    pub(super) event: String,
    #[serde(default)]
    pub(super) data: Value,
}

/// The events since a subscribe.
pub(super) struct QmpEvents {
    events: broadcast::Receiver<QmpEvent>,
}

impl QmpEvents {
    pub(super) async fn until(
        &mut self,
        wanted: impl Fn(&QmpEvent) -> bool,
    ) -> Result<QmpEvent, Fault> {
        loop {
            match self.events.recv().await {
                Ok(event) if wanted(&event) => return Ok(event),
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    panic!("A subscriber reads QEMU's events as they come")
                }
                Err(broadcast::error::RecvError::Closed) => {
                    return Err(Fault::Guest(GuestFault(
                        "Exited: its QMP socket closed".into(),
                    )));
                }
            }
        }
    }
}
