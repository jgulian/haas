use std::path::Path;
use std::sync::Mutex;

use async_trait::async_trait;
use rmpv::Value;

use crate::messages::{self, GuestMessage, Io, Refused};
use crate::state::State;
use domain::shell::GuestCommand;
use domain::{DriveError, Fault, PROGRAMS};
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

const CHANNEL_NAME: &str = "guest_tools";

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
        let request = messages::shell_request(id, command);
        self.control
            .send_message(MessageTarget::Channel(CHANNEL_NAME.to_owned()), request);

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
        let request = messages::io_request(id, stdin);
        self.control
            .send_message(MessageTarget::Channel(CHANNEL_NAME.to_owned()), request);

        receiver
            .await
            .expect("The io response channel stays open while a request is in flight")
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
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");
        drive
            .write(
                &Path::new(PROGRAMS).join("guest_tools.py"),
                include_bytes!("guest_tools.py"),
            )
            .map_err(|error| match error {
                DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for guest_tools"),
                error => {
                    panic!("Putting guest_tools on the drive only fails on a full disk: {error:?}")
                }
            })?;
        drop(drive);
        self.control.open_channel(CHANNEL_NAME);

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/guest_tools.py" </dev/null >/dev/null 2>&1"#,
            PROGRAMS,
        ]);
        shell.run(&start).await?.succeeded()?;

        Ok(())
    }

    async fn on_channel_message(&self, channel: &str, message: Value) -> Result<(), Fault> {
        assert_eq!(
            channel, CHANNEL_NAME,
            "GuestTools only receives messages from its own channel"
        );

        let parsed = GuestMessage::parse(&message)?;
        match parsed {
            GuestMessage::Started { id } => {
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
            GuestMessage::Io { id, io } => {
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
            GuestMessage::Refused { id, why } => {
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
            GuestMessage::Completed { id } => {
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
        let id = message["id"]
            .as_u64()
            .expect("A capability message to guest_tools carries a command id");
        self.state.lock().unwrap().track_forwarded(id, machine);
        self.control
            .send_message(MessageTarget::Channel(CHANNEL_NAME.to_owned()), message);

        Ok(())
    }
}
