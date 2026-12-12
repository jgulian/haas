use std::any::type_name;
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Mutex as StdMutex;
use std::{env, mem};

use async_trait::async_trait;
use reqwest::Client;
use rmpv::Value;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;

use super::config::HarnessConfiguration;
use super::guest_request;
use super::save::HarnessSave;
use super::turn_event::TurnEvent;
use super::turn_state::{HarnessEffect, HarnessEvent, TurnState};
use crate::ModelTranslator;
use crate::database::{self, HistoryEntry, SendMessageListener, SendMessageRequest};
use domain::Fault;
use domain::shell::GuestCommand;
use haas_harness_proxy::{GuestAnswer, GuestRequest};
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

const CHANNEL_NAME: &str = "harness";

/// Shared harness capability serving the host-side model (`/v1/`) and MCP
/// (`/mcp/`) proxies over the `harness` guest channel. Each of the guest's
/// requests is answered in a task of its own ([`Self::start_answering`]), so
/// the machine runs and saves while one waits for its answer.
///
/// It also runs the session's turns, as the state machine [`TurnState`]: it
/// boots the VM for a user message and hands it to the agent, and when the
/// agent's turn ends it records the agent's history and shuts the VM down.
pub struct HarnessCapability<T: ModelTranslator> {
    config: HarnessConfiguration,
    client: Client,
    control: Control,
    translator: PhantomData<fn() -> T>,
    /// Where the agent's turns are. Each event holds it from its state change
    /// through its last effect ([`HarnessCapability::handle`]), so events
    /// take turns.
    turn: Mutex<TurnState>,
    /// [`TurnState::reading_after`] of `turn` after the last event, which the
    /// request reader waits on.
    reading_after: watch::Sender<Option<i64>>,
    /// The task reading the session's requests ([`read_requests`]), which is
    /// stopped when the capability is dropped.
    reader: JoinHandle<()>,
    /// The guest's requests the guest hasn't been given an answer to, by the ID
    /// `haas-harness-proxy` waits for each under.
    unanswered: StdMutex<BTreeMap<u64, Answering>>,
    /// The last entry of the agent's history in the database, or `None` before
    /// the first. Only [`HarnessCapability::make`] changes it, so it changes
    /// under `turn`.
    history_end: StdMutex<Option<i64>>,
}

/// A request of the guest's being answered, and the task answering it
/// ([`HarnessCapability::start_answering`]), which is stopped when this is
/// dropped.
struct Answering {
    request: GuestRequest,
    task: JoinHandle<()>,
}

/// What a harness sends itself, so it takes it in a hook, which a save never
/// sees halfway through. [`read_requests`] says why a task can't take it
/// itself.
#[derive(Serialize, Deserialize)]
enum OwnMessage {
    /// The request reader read this request.
    Request(SendMessageRequest),
    /// The guest's request `id` was answered with `answer`, or the model call
    /// it made failed for the reason it gives ([`guest_request::answer`]).
    Answer {
        id: u64,
        answer: Result<GuestAnswer, String>,
    },
}

impl<T: ModelTranslator> Drop for HarnessCapability<T> {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

impl Drop for Answering {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl<T: ModelTranslator> HarnessCapability<T> {
    /// The address of the harness capability on `control`'s machine.
    fn address(control: &Control) -> CapabilityAddress {
        CapabilityAddress {
            machine: control.instance().id,
            name: <Self as Capability>::name().to_owned(),
        }
    }

    /// Takes `event` as [`TurnState::on_event`] does and makes its effects in
    /// order, holding the turn state throughout, then tells the request
    /// reader what it reads after.
    async fn handle(&self, event: HarnessEvent) {
        let mut turn = self.turn.lock().await;
        for effect in turn.on_event(event) {
            self.make(effect).await;
        }
        let reading_after = turn.reading_after();
        self.reading_after
            .send_if_modified(|now| mem::replace(now, reading_after) != reading_after);
    }

    /// Makes `effect`. The history it changes is that of the session this
    /// capability's machine is an instance of ([`Control::instance`]):
    /// entries are added after `history_end`, which moves to the last of
    /// them, and a commit makes `history_end` the session's end.
    async fn make(&self, effect: HarnessEffect) {
        let session = self.control.instance().session;
        match effect {
            HarnessEffect::RequestCheckpoint(change) => {
                self.control.request_checkpoint(false, change);
            }
            HarnessEffect::TellTurnListeners(event) => {
                tell_turn_listeners(&self.control, &self.config.turn_listeners, event);
            }
            HarnessEffect::GiveAgent { agent, message } => {
                let message =
                    rmpv::ext::to_value(message).expect("A UserMessage serializes to msgpack");
                self.control
                    .send_message(MessageTarget::Capability(agent), message);
            }
            HarnessEffect::AddHistoryEntries(items) => {
                let entries: Vec<HistoryEntry> = items
                    .into_iter()
                    .map(|item| HistoryEntry {
                        checkpoint: None,
                        committed: false,
                        item,
                    })
                    .collect();
                let after = *self.history_end.lock().unwrap();
                let end =
                    database::add_history_entries(&database(), session, after, &entries).await;
                *self.history_end.lock().unwrap() = end;
            }
            HarnessEffect::CommitHistoryEntries { checkpoint } => {
                let end = *self.history_end.lock().unwrap();
                database::commit_history_entries(&database(), session, checkpoint, end).await;
            }
        }
    }

    /// Starts answering the guest's request `id`, as [`guest_request::answer`]
    /// does, in a task that passes the answer on to this harness as
    /// [`OwnMessage::Answer`].
    fn start_answering(&self, id: u64, request: GuestRequest) -> Result<Answering, Fault> {
        let answer = guest_request::answer::<T>(&request, &self.client, &self.config)?;
        let control = self.control.clone();
        let harness = Self::address(&control);
        let task = tokio::spawn(async move {
            let answer = answer.await;
            let message = rmpv::ext::to_value(OwnMessage::Answer { id, answer })
                .expect("An answer serializes to msgpack");
            control.send_message(MessageTarget::Capability(harness), message);
        });

        Ok(Answering { request, task })
    }

    /// Gives the guest `answer` to its request `id` if the guest still waits
    /// for it: the request is unanswered, and the VM is on, so it's still
    /// on the boot that made the request, whose
    /// requests [`Capability::on_boot`] forgets. A restored harness can be
    /// passed two answers to one request, the one its save's messages held
    /// and the one it made again, and gives the first. When the answer is why
    /// the request's model call failed, it faults with [`Fault::Model`]
    /// instead, and the request stays unanswered, so a restore from the
    /// checkpoint the fault takes makes the call again.
    fn give_answer(&self, id: u64, answer: Result<GuestAnswer, String>) -> Result<(), Fault> {
        let vm_on = self.control.drive().is_none();
        let mut unanswered = self.unanswered.lock().unwrap();
        if !vm_on || !unanswered.contains_key(&id) {
            return Ok(());
        }
        let answer = answer.map_err(Fault::Model)?;
        unanswered.remove(&id);
        let answer = rmpv::ext::to_value((id, answer)).expect("An answer serializes to msgpack");
        self.control
            .send_message(MessageTarget::Channel(CHANNEL_NAME.to_owned()), answer);

        Ok(())
    }
}

#[async_trait]
impl<T: ModelTranslator> Capability for HarnessCapability<T> {
    fn name() -> &'static str {
        type_name::<HarnessCapability<T>>()
    }

    /// Loads the harness, which starts answering again each request its save
    /// holds unanswered: the guest restored with the save still waits for
    /// them, and the answers made before the save left with the machine
    /// that made them, unless its saved messages hold one
    /// ([`Self::give_answer`]).
    fn load(state: Value, control: Control) -> Self {
        let save = HarnessSave::from(state);
        let (reading_after, reader_waits_on) = watch::channel(save.turn.reading_after());
        let reader = tokio::spawn(read_requests(
            control.clone(),
            Self::address(&control),
            reader_waits_on,
        ));
        let harness = HarnessCapability {
            config: save.configuration,
            client: Client::new(),
            control,
            translator: PhantomData,
            turn: Mutex::new(save.turn),
            reading_after,
            reader,
            unanswered: StdMutex::new(BTreeMap::new()),
            history_end: StdMutex::new(save.history_end),
        };

        let unanswered = save
            .unanswered
            .into_iter()
            .map(|(id, request)| {
                let answering = harness
                    .start_answering(id, request)
                    .expect("A saved request was read when the guest sent it");
                (id, answering)
            })
            .collect();
        *harness.unanswered.lock().unwrap() = unanswered;

        harness
    }

    /// Saves the configuration, the turn state and the history end, which no
    /// event holds, since the machine saves its capabilities only between
    /// hooks, and the requests the guest waits for answers to.
    fn save(&self) -> Value {
        let turn = self
            .turn
            .try_lock()
            .expect("A harness is saved between events");
        let unanswered = self
            .unanswered
            .lock()
            .unwrap()
            .iter()
            .map(|(id, answering)| (*id, answering.request.clone()))
            .collect();

        Value::from(HarnessSave {
            configuration: self.config.clone(),
            turn: turn.clone(),
            unanswered,
            history_end: *self.history_end.lock().unwrap(),
        })
    }

    fn on_prepare(&mut self) -> Result<(), Fault> {
        self.control.open_channel(CHANNEL_NAME);

        Ok(())
    }

    /// Starts `haas-harness-proxy`, after forgetting the requests of the
    /// guest's last boot, which no one waits for an answer to any more.
    async fn on_boot(&self) -> Result<(), Fault> {
        self.unanswered.lock().unwrap().clear();
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#""$0" "$@" </dev/null >/dev/null 2>&1"#,
            haas_guest_tools::PATH,
            "start",
            "--ready-line",
            "http://",
            haas_harness_proxy::PATH,
        ]);
        shell.run(&start).await?.succeeded()?;

        Ok(())
    }

    /// Starts answering the guest's request ([`Self::start_answering`]), which
    /// waits for its answer until it's given.
    async fn on_channel_message(&self, channel: &str, message: Value) -> Result<(), Fault> {
        assert_eq!(
            channel, CHANNEL_NAME,
            "HarnessCapability only receives messages from its own channel"
        );
        let (id, request): (u64, GuestRequest) = rmpv::ext::from_value(message)
            .map_err(|_| Fault::Guest("harness: A message that isn't an HTTP request"))?;
        let mut unanswered = self.unanswered.lock().unwrap();
        if unanswered.contains_key(&id) {
            return Err(Fault::Guest(
                "harness: A request under the ID of one that isn't answered",
            ));
        }
        let answering = self.start_answering(id, request)?;
        unanswered.insert(id, answering);

        Ok(())
    }

    /// Takes an [`OwnMessage`]: a request its reader passed on, as an event
    /// ([`Self::handle`]), or an answer, which it gives the guest
    /// ([`Self::give_answer`]). Or takes a [`super::AgentEvent`] from the
    /// agent's capability on this machine, as an event.
    async fn on_capability_message(
        &self,
        sender: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        if sender != Self::address(&self.control) {
            self.handle(HarnessEvent::Agent {
                agent: sender,
                event: message.into(),
            })
            .await;

            return Ok(());
        }

        match rmpv::ext::from_value(message).expect("A harness sends itself OwnMessages") {
            OwnMessage::Request(request) => self.handle(HarnessEvent::Request(request)).await,
            OwnMessage::Answer { id, answer } => self.give_answer(id, answer)?,
        }

        Ok(())
    }

    /// Takes `checkpoint` as an event ([`Self::handle`]), with whether it holds
    /// the VM shut down. It's called before the machine runs on from
    /// `checkpoint`, so the VM is as `checkpoint` holds it, and its drive
    /// is offline exactly while it's shut down ([`domain::Domain::drive`]).
    async fn checkpoint_complete(&self, checkpoint: i64) {
        let vm_shut_down = self.control.drive().is_some();
        self.handle(HarnessEvent::CheckpointComplete {
            checkpoint,
            vm_shut_down,
        })
        .await;
    }
}

/// Passes the requests of the session `control`'s machine is an instance of to
/// the harness at `harness` on that machine, as capability messages, so the
/// harness reads each in a hook, as an event like any other. Read in this task,
/// a request could be saved halfway through: a moved cursor without the message
/// it gave the agent, since [`machine::Machine::checkpoint_and_pause`]
/// saves the machine's messages before its capabilities. It passes on one at a
/// time: the first after the request `reading_after` gives, once it gives one.
/// Then it waits for `reading_after` to change, which it does once the harness
/// reads the request or stops reading, and a request the harness didn't read is
/// passed on again.
async fn read_requests(
    control: Control,
    harness: CapabilityAddress,
    mut reading_after: watch::Receiver<Option<i64>>,
) {
    let pool = database();
    database::create_tables(&pool).await;
    let mut requests = SendMessageListener::new(&pool, control.instance().session).await;

    loop {
        let after = reading_after
            .wait_for(Option::is_some)
            .await
            .expect("The capability outlives its request reader")
            .expect("The reader waited for a request to read after");
        let request = requests.next_after(after).await;
        let message = rmpv::ext::to_value(OwnMessage::Request(request))
            .expect("A request serializes to msgpack");
        control.send_message(MessageTarget::Capability(harness.clone()), message);
        reading_after
            .changed()
            .await
            .expect("The capability outlives its request reader");
    }
}

/// Sends `event` to each of `turn_listeners` as a capability message.
fn tell_turn_listeners(control: &Control, turn_listeners: &[CapabilityAddress], event: TurnEvent) {
    let message = rmpv::ext::to_value(event).expect("A TurnEvent serializes to msgpack");

    for listener in turn_listeners {
        control.send_message(MessageTarget::Capability(listener.clone()), message.clone());
    }
}

/// The environment variable that names the Postgres server, which the haas
/// binary also reads its `--postgres-url` from.
const POSTGRES_URL_VARIABLE: &str = "HAAS_POSTGRES_URL";

/// The database the harness reads its session's requests from and writes its
/// agent's history to, connected to on first use. Each call makes its own pool:
/// the request reader keeps one, and each change to the history uses one.
///
/// It's taken from the environment, which is bad: a harness on a worker started
/// with `--postgres-url` and no variable can't find its database, and nothing
/// in the capability's signature says it uses one. A capability is only given
/// its state and its [`Control`], so there's no better place to get it today.
///
/// TODO: refactor so capabilities are passed the configuration and services
/// they need.
fn database() -> PgPool {
    let url = env::var(POSTGRES_URL_VARIABLE)
        .expect("HAAS_POSTGRES_URL names the Postgres server for a harness");

    PgPool::connect_lazy(&url).expect("HAAS_POSTGRES_URL is a Postgres URL")
}
