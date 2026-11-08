use std::time::SystemTime;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::Capability;
use crate::{
    domain::{
        Domain, DomainSpecification, GuestFault, PROGRAMS,
        channel::{CheckpointedReceiver, CheckpointedSender, Sent},
        shell::{GuestCommand, GuestShell},
    },
    testing,
};

/// Sends the host's first message back. It then stays connected, since the host drops a message
/// whose sender closes before the host takes it.
const ECHO: &str = r#"from channel import Channel

channel = Channel.connect("echo")
channel.send({"echo": channel.receive()})
channel.receive()
"#;

#[derive(Default)]
struct Echo {
    channel: Option<Mutex<(CheckpointedSender<Value>, CheckpointedReceiver<Value>)>>,
}

#[async_trait]
impl Capability for Echo {
    fn channel(&self) -> &'static str {
        "echo"
    }

    fn attach(
        &mut self,
        to_guest: CheckpointedSender<Value>,
        from_guest: CheckpointedReceiver<Value>,
    ) {
        self.channel = Some(Mutex::new((to_guest, from_guest)));
    }

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        shell
            .write(&format!("{PROGRAMS}/echo.py"), ECHO.as_bytes())
            .await
    }

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault> {
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"setsid python3 -B "$0/echo.py" </dev/null >"$1" 2>&1 &"#,
            PROGRAMS,
            log,
        ]);

        shell.run(&start).await?.succeeded(&start)?;

        Ok(())
    }

    fn save(&self) -> Value {
        Value::Null
    }
}

async fn an_added_capability_s_program_echoes_the_host<D: Domain>(
    mut specification: D::Specification,
) {
    let scratch = testing::scratch();
    specification.set_time(SystemTime::now());
    specification.add_capability(Echo::default());
    let vm = D::boot(specification, scratch.path()).await.unwrap();
    let echo = vm.get_capability::<Echo>().unwrap();
    let mut channel = echo.channel.as_ref().unwrap().lock().await;
    let (to_guest, from_guest) = &mut *channel;

    // Request: the host says hi to the echo program.
    to_guest.send(json!("hi"));

    // Response: the echo program sends it back.
    let echoed = from_guest.receive().await;

    drop(channel);
    vm.kill().await;
    assert_eq!(echoed, Some(Sent::Message(json!({"echo": "hi"}))));
}

mod firecracker {
    use crate::{
        domain::{FirecrackerSpecification, FirecrackerVm},
        testing,
    };

    #[tokio::test]
    async fn an_added_capability_s_program_echoes_the_host() {
        let specification = FirecrackerSpecification::new(testing::alpine_firecracker());

        super::an_added_capability_s_program_echoes_the_host::<FirecrackerVm>(specification).await;
    }
}
