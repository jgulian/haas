use std::sync::Mutex;

use async_trait::async_trait;
use rmpv::Value;

use crate::messages::{Io, Refused};
use crate::state::State;
use domain::Fault;
use domain::shell::GuestCommand;
use haas_guest_tools::{Reply, Request};
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

const CHANNEL_NAME: &str = "guest_tools";

/// The guest's end, `haas-guest-tools`, where the images put it.
const PROGRAM: &str = "/usr/local/bin/haas-guest-tools";

/// Host end of the `guest_tools` capability.
pub struct GuestTools {
    state: Mutex<State>,
    control: Control,
}

impl GuestTools {
    /// Starts `command` in the guest as root without waiting for it to exit,
    /// returning its command ID or why the guest refused to start it.
    pub async fn start(&self, command: &[&str]) -> Result<u64, Refused> {
        assert!(!command.is_empty(), "A command names its program");
        let (id, receiver) = self.state.lock().unwrap().allocate_start();
        let argv = command
            .iter()
            .map(|&argument| argument.to_owned())
            .collect();
        self.send(&Request::Shell { id, argv });

        receiver
            .await
            .expect("The start response channel stays open while a request is in flight")?;

        Ok(id)
    }

    /// Sends `stdin` to command `id` and returns any output produced so far.
    /// When `wait_for_completion` is true, waits for the guest's completion
    /// signal and drains output until the exit code arrives.
    pub async fn io(
        &self,
        id: u64,
        stdin: &[u8],
        wait_for_completion: bool,
    ) -> Result<Io, Refused> {
        let completion =
            wait_for_completion.then(|| self.state.lock().unwrap().register_completion(id));

        let mut response = match self.send_io(id, stdin).await {
            Ok(response) => response,
            Err(refused) => {
                if wait_for_completion {
                    self.state.lock().unwrap().clear_completion(id);
                }
                return Err(refused);
            }
        };

        if let Some(completion) = completion {
            if response.exit.is_some() {
                self.state.lock().unwrap().clear_completion(id);
            } else {
                completion
                    .await
                    .expect("The completion channel stays open while waiting");
                while response.exit.is_none() {
                    let rest = self.send_io(id, b"").await?;
                    response.output.extend(rest.output);
                    response.exit = rest.exit;
                }
            }
        }

        Ok(response)
    }

    /// Runs `command` with `stdin` until it exits, returning its exit code and
    /// combined output.
    pub async fn run(&self, command: &[&str], stdin: &[u8]) -> Result<(i32, Vec<u8>), Refused> {
        let id = self.start(command).await?;
        let io = self.io(id, stdin, true).await?;

        Ok((
            io.exit.expect("waiting for completion yields an exit code"),
            io.output,
        ))
    }

    /// Registers an in-flight `io` request for command `id`, sends it to the
    /// guest, and waits for the guest's `io` reply.
    async fn send_io(&self, id: u64, stdin: &[u8]) -> Result<Io, Refused> {
        let receiver = self.state.lock().unwrap().register_io(id);
        let input = stdin.to_vec();
        self.send(&Request::Io { id, input });

        receiver
            .await
            .expect("The io response channel stays open while a request is in flight")
    }

    /// Sends `request` to the guest.
    fn send(&self, request: &Request) {
        let request = rmpv::ext::to_value(request).expect("A request serializes to msgpack");
        self.control
            .send_message(MessageTarget::Channel(CHANNEL_NAME.to_owned()), request);
    }
}

#[async_trait]
impl Capability for GuestTools {
    fn load(state: Value, control: Control) -> Self {
        let mut inner = State::default();
        inner.load(state);

        GuestTools {
            state: Mutex::new(inner),
            control,
        }
    }

    fn save(&self) -> Value {
        // these needs to work under concurrency, we should use
        // this to drive some assumptions about the behavior of
        // the instance manager like maybe pausing messages.
        self.state.lock().unwrap().save()
    }

    fn on_prepare(&mut self) -> Result<(), Fault> {
        self.control.open_channel(CHANNEL_NAME);

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let start = GuestCommand::new(&["sh", "-c", r#""$0" </dev/null >/dev/null 2>&1"#, PROGRAM]);
        shell.run(&start).await?.succeeded()?;

        Ok(())
    }

    async fn on_channel_message(&self, channel: &str, message: Value) -> Result<(), Fault> {
        assert_eq!(
            channel, CHANNEL_NAME,
            "GuestTools only receives messages from its own channel"
        );

        let reply = rmpv::ext::from_value(message.clone())
            .map_err(|_| Fault::Guest("guest_tools: A message that isn't the expected one"))?;
        match reply {
            Reply::Started { id } => {
                if let Some(target) = self.state.lock().unwrap().forwarded_target(id, false) {
                    self.control
                        .send_message(MessageTarget::Capability(target), message);
                    return Ok(());
                }
                let waiter = self.state.lock().unwrap().take_start_waiter(id);
                let Some(waiter) = waiter else {
                    return Err(Fault::Guest(
                        "guest_tools: A started reply for an unknown request",
                    ));
                };
                let _ = waiter.send(Ok(()));
            }
            Reply::Io { id, output, exit } => {
                let io = Io { output, exit };
                if let Some(target) = self
                    .state
                    .lock()
                    .unwrap()
                    .forwarded_target(id, io.exit.is_some())
                {
                    self.control
                        .send_message(MessageTarget::Capability(target), message);
                    return Ok(());
                }
                let waiter = self.state.lock().unwrap().take_io_waiter(id);
                let Some(waiter) = waiter else {
                    return Err(Fault::Guest(
                        "guest_tools: An io reply for an unknown request",
                    ));
                };
                let _ = waiter.send(Ok(io));
            }
            Reply::Refused { id, why } => {
                if let Some(target) = self.state.lock().unwrap().forwarded_target(id, true) {
                    self.control
                        .send_message(MessageTarget::Capability(target), message);
                    return Ok(());
                }
                let (start_waiter, io_waiter) = {
                    let mut state = self.state.lock().unwrap();
                    (state.take_start_waiter(id), state.take_io_waiter(id))
                };
                if let Some(waiter) = start_waiter {
                    let _ = waiter.send(Err(Refused(why)));
                } else if let Some(waiter) = io_waiter {
                    let _ = waiter.send(Err(Refused(why)));
                } else {
                    return Err(Fault::Guest(
                        "guest_tools: A refused reply for an unknown request",
                    ));
                }
            }
            Reply::Completed { id } => {
                if let Some(target) = self.state.lock().unwrap().forwarded_target(id, false) {
                    self.control
                        .send_message(MessageTarget::Capability(target), message);
                    return Ok(());
                }
                if let Some(waiter) = self.state.lock().unwrap().take_completion_waiter(id) {
                    let _ = waiter.send(());
                }
            }
        }

        Ok(())
    }

    async fn on_capability_message(
        &self,
        machine: CapabilityAddress,
        message: Value,
    ) -> Result<(), Fault> {
        let request: Request = rmpv::ext::from_value(message.clone())
            .expect("A capability message to guest_tools is a request");
        self.state
            .lock()
            .unwrap()
            .track_forwarded(request.id(), machine);
        self.control
            .send_message(MessageTarget::Channel(CHANNEL_NAME.to_owned()), message);

        Ok(())
    }
}
