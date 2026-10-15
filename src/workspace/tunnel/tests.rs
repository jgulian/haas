use std::net::{Ipv4Addr, SocketAddrV4};

use tokio::{io::AsyncBufReadExt, task::JoinHandle};

use super::*;

const WORKSPACE: WorkspaceId = WorkspaceId(7);

async fn start() -> (Tunnels, JoinHandle<Result<()>>) {
    let listen = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0).into();
    let (tunnels, listener) = Tunnels::bind(listen).await.unwrap();
    let serving = tunnels.clone();
    let server = tokio::spawn(async move { serving.serve(listener).await });

    (tunnels, server)
}

fn header(open: TunnelOpen) -> TunnelHeader {
    TunnelHeader {
        workspace: WORKSPACE,
        open,
    }
}

/// Reads `socket` to its end, and returns whether it ended with a reset.
async fn was_reset(socket: &mut TcpStream) -> bool {
    let mut rest = Vec::new();
    match socket.read_to_end(&mut rest).await {
        Ok(_) => false,
        Err(error) => error.kind() == std::io::ErrorKind::ConnectionReset,
    }
}

#[tokio::test]
async fn connections_for_a_workspace_this_service_does_not_hold_are_reset() {
    let (tunnels, server) = start().await;
    for open in [
        TunnelOpen::Control,
        TunnelOpen::Stream(0),
        TunnelOpen::Port(NonZeroU16::new(3000).unwrap()),
    ] {
        let mut socket = header(open).connect(tunnels.address()).await.unwrap();

        assert!(was_reset(&mut socket).await, "{open:?}");
    }
    server.abort();
}

#[tokio::test]
async fn an_unknown_stream_or_a_port_without_a_running_vm_is_reset() {
    let (tunnels, server) = start().await;
    let _holding = tunnels.hold(WORKSPACE, Relay::default());
    for open in [
        TunnelOpen::Stream(0),
        TunnelOpen::Port(NonZeroU16::new(3000).unwrap()),
    ] {
        let mut socket = header(open).connect(tunnels.address()).await.unwrap();

        assert!(was_reset(&mut socket).await, "{open:?}");
    }
    server.abort();
}

#[tokio::test]
async fn a_newer_control_connection_supersedes_the_older_one() {
    let (tunnels, server) = start().await;
    let _holding = tunnels.hold(WORKSPACE, Relay::default());
    let older = header(TunnelOpen::Control)
        .connect(tunnels.address())
        .await
        .unwrap();
    let mut older = BufReader::new(older).lines();
    // The older connection holds the tunnel once the registry names it.
    while tunnels
        .with_held(WORKSPACE, |held| held.control.is_none())
        .unwrap()
    {
        tokio::task::yield_now().await;
    }

    let _newer = header(TunnelOpen::Control)
        .connect(tunnels.address())
        .await
        .unwrap();

    let line = older.next_line().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<ControlEvent>(&line).unwrap(),
        ControlEvent::Superseded
    );
    assert_eq!(older.next_line().await.unwrap(), None);
    server.abort();
}

#[tokio::test]
async fn a_control_connection_ends_without_superseding_when_the_holder_lets_go() {
    let (tunnels, server) = start().await;
    let holding = tunnels.hold(WORKSPACE, Relay::default());
    let control = header(TunnelOpen::Control)
        .connect(tunnels.address())
        .await
        .unwrap();
    let mut control = BufReader::new(control).lines();
    while tunnels
        .with_held(WORKSPACE, |held| held.control.is_none())
        .unwrap()
    {
        tokio::task::yield_now().await;
    }

    drop(holding);

    assert_eq!(control.next_line().await.unwrap(), None);
    server.abort();
}

#[tokio::test]
async fn a_closed_control_connection_lets_go_of_the_tunnel() {
    let (tunnels, server) = start().await;
    let _holding = tunnels.hold(WORKSPACE, Relay::default());
    let control = header(TunnelOpen::Control)
        .connect(tunnels.address())
        .await
        .unwrap();
    while tunnels
        .with_held(WORKSPACE, |held| held.control.is_none())
        .unwrap()
    {
        tokio::task::yield_now().await;
    }

    drop(control);

    while tunnels
        .with_held(WORKSPACE, |held| held.control.is_some())
        .unwrap()
    {
        tokio::task::yield_now().await;
    }
    server.abort();
}
