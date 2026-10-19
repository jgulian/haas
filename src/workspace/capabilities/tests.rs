use std::net::Ipv4Addr;

use tokio::{process::Command, sync::mpsc};

use super::{network::DATA_NIC, *};
use crate::workspace::channel::ChannelPositions;

async fn capability_provider() -> CapabilityProvider {
    CapabilityProvider {
        network: NetworkManager::new((Ipv4Addr::LOCALHOST, 0).into())
            .await
            .unwrap(),
    }
}

fn arguments(command: &Command) -> Vec<String> {
    command
        .as_std()
        .get_args()
        .map(|argument| argument.to_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn a_vm_without_capabilities_gets_no_devices_beyond_the_core() {
    let mut command = Command::new("qemu-system-x86_64");
    let lives = Capabilities {
        network: None,
        hibernation: None,
        codex_exec_server: None,
    }
    .launch(
        &capability_provider().await,
        &CapabilityHandles::default(),
        ResumeFrom::Boot,
        &mut command,
        &Connection::start(mpsc::channel(1).1, ChannelPositions::default()),
    )
    .unwrap();

    assert!(arguments(&command).is_empty());
    assert!(lives.network.is_none());
    lives.close().await.unwrap();
}

#[tokio::test]
async fn the_network_capability_attaches_the_data_card_to_its_relay() {
    let mut command = Command::new("qemu-system-x86_64");
    let lives = Capabilities::default()
        .launch(
            &capability_provider().await,
            &CapabilityHandles::default(),
            ResumeFrom::Boot,
            &mut command,
            &Connection::start(mpsc::channel(1).1, ChannelPositions::default()),
        )
        .unwrap();

    let arguments = arguments(&command);
    assert_eq!(arguments[0], "-netdev");
    assert!(
        arguments[1].starts_with("stream,id=data,addr.type=fd,addr.str="),
        "{}",
        arguments[1]
    );
    assert_eq!(arguments[2..], ["-device".into(), DATA_NIC.device("data")]);
    assert!(lives.network.is_some());
    lives.close().await.unwrap();
}
