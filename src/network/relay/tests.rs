use super::*;
use crate::network::{LocalNetworkManager, NetworkAttachment, NetworkManager};
use tokio::net::TcpListener;

struct Guest {
    device: FrameDevice,
    inbound: mpsc::Receiver<Bytes>,
    interface: Interface,
    sockets: SocketSet<'static>,
    started: std::time::Instant,
}

impl Guest {
    fn new(attachment: NetworkAttachment) -> Self {
        let mut device = FrameDevice {
            incoming: None,
            outgoing: attachment.outbound,
        };
        let mut config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into());
        config.random_seed = 42;
        let mut interface = Interface::new(config, &mut device, Instant::ZERO);
        interface.update_ip_addrs(|addresses| {
            addresses
                .push(IpCidr::new(Ipv4Address::new(192, 0, 2, 2).into(), 24))
                .unwrap();
        });
        interface
            .routes_mut()
            .add_default_ipv4_route(GATEWAY)
            .unwrap();
        Self {
            device,
            inbound: attachment.inbound,
            interface,
            sockets: SocketSet::new(vec![]),
            started: std::time::Instant::now(),
        }
    }

    fn connect(&mut self, destination: SocketAddrV4, port: u16) -> SocketHandle {
        let mut socket = tcp::Socket::new(
            tcp::SocketBuffer::new(vec![0; 4096]),
            tcp::SocketBuffer::new(vec![0; 4096]),
        );
        socket
            .connect(
                self.interface.context(),
                (*destination.ip(), destination.port()),
                port,
            )
            .unwrap();
        self.sockets.add(socket)
    }

    fn socket(&mut self, handle: SocketHandle) -> &mut tcp::Socket<'static> {
        self.sockets.get_mut(handle)
    }

    async fn tick(&mut self) {
        let now = Instant::from_millis(self.started.elapsed().as_millis() as i64);
        for _ in 0..64 {
            let Ok(frame) = self.inbound.try_recv() else {
                break;
            };
            self.device.incoming = Some(frame);
            self.interface
                .poll_ingress_single(now, &mut self.device, &mut self.sockets);
        }
        self.interface.poll_maintenance(now);
        self.interface
            .poll_egress(now, &mut self.device, &mut self.sockets);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn setup() -> (
    LocalNetworkManager,
    crate::network::NetworkSessionId,
    Guest,
    JoinHandle<Result<()>>,
) {
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await.unwrap();
    let guest = Guest::new(manager.attach(id).await.unwrap());
    let session = sessions.recv().await.unwrap();
    let task = tokio::spawn(session.run());
    (manager, id, guest, task)
}

#[tokio::test]
async fn concurrent_streams_backpressure_and_guest_half_close() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let std::net::SocketAddr::V4(destination) = listener.local_addr()? else {
            unreachable!()
        };
        let server = tokio::spawn(async move {
            let mut tasks = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await?;
                tasks.push(tokio::spawn(async move {
                    let mut request = Vec::new();
                    stream.read_to_end(&mut request).await?;
                    stream.write_all(&request).await?;
                    stream.shutdown().await?;
                    Ok::<_, anyhow::Error>(())
                }));
            }
            for task in tasks {
                task.await??;
            }
            Ok::<_, anyhow::Error>(())
        });
        let (manager, id, mut guest, relay) = setup().await;
        let handles = [
            guest.connect(destination, 40001),
            guest.connect(destination, 40002),
        ];
        let payloads = [vec![0x41; 256 * 1024], vec![0x62; 192 * 1024]];
        let mut sent = [0, 0];
        let mut received = [Vec::new(), Vec::new()];
        let mut closed = [false, false];
        let delay_reads_until = std::time::Instant::now() + Duration::from_millis(250);
        loop {
            guest.tick().await;
            for i in 0..2 {
                let socket = guest.socket(handles[i]);
                if socket.can_send() && sent[i] < payloads[i].len() {
                    sent[i] += socket.send_slice(&payloads[i][sent[i]..])?;
                }
                if sent[i] == payloads[i].len() && !closed[i] {
                    socket.close();
                    closed[i] = true;
                }
                if std::time::Instant::now() >= delay_reads_until && socket.can_recv() {
                    socket.recv(|data| {
                        received[i].extend_from_slice(data);
                        (data.len(), ())
                    })?;
                }
            }
            if (0..2).all(|i| closed[i] && !guest.socket(handles[i]).may_recv()) {
                break;
            }
        }
        assert_eq!(received, payloads);
        server.await??;
        manager.close(id).await?;
        relay.await??;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn upstream_refusal_resets_guest() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let std::net::SocketAddr::V4(destination) = listener.local_addr()? else {
            unreachable!()
        };
        drop(listener);
        let (manager, id, mut guest, relay) = setup().await;
        let handle = guest.connect(destination, 40003);
        while guest.socket(handle).state() != tcp::State::Closed {
            guest.tick().await;
        }
        manager.close(id).await?;
        relay.await??;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn close_session_closes_upstream() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let std::net::SocketAddr::V4(destination) = listener.local_addr()? else {
            unreachable!()
        };
        let (manager, id, mut guest, relay) = setup().await;
        let handle = guest.connect(destination, 40004);
        while guest.socket(handle).state() != tcp::State::Established {
            guest.tick().await;
        }
        let (mut stream, _) = listener.accept().await?;
        manager.close(id).await?;
        relay.await??;
        assert_eq!(stream.read(&mut [0; 1]).await?, 0);
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn duplicate_syn_and_upstream_half_close() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let std::net::SocketAddr::V4(destination) = listener.local_addr()? else {
            unreachable!()
        };
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            stream.write_all(b"hello").await?;
            stream.shutdown().await?;
            let mut response = Vec::new();
            stream.read_to_end(&mut response).await?;
            assert_eq!(response, b"goodbye");
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
            Ok::<_, anyhow::Error>(())
        });
        let (manager, id, mut guest, relay) = setup().await;
        let (sender, mut receiver) = mpsc::channel::<Bytes>(64);
        let outgoing = std::mem::replace(&mut guest.device.outgoing, sender);
        let duplicate = tokio::spawn(async move {
            while let Some(frame) = receiver.recv().await {
                if Flow::syn(&frame).is_some() {
                    outgoing.send(frame.clone()).await.unwrap();
                }
                outgoing.send(frame).await.unwrap();
            }
        });
        let handle = guest.connect(destination, 40005);
        let mut received = Vec::new();
        loop {
            guest.tick().await;
            let socket = guest.socket(handle);
            if socket.can_recv() {
                socket.recv(|bytes| {
                    received.extend_from_slice(bytes);
                    (bytes.len(), ())
                })?;
            }
            if socket.state() == tcp::State::CloseWait {
                break;
            }
        }
        assert_eq!(received, b"hello");
        guest.socket(handle).send_slice(b"goodbye")?;
        guest.socket(handle).close();
        while !server.is_finished() {
            guest.tick().await;
        }
        server.await??;
        manager.close(id).await?;
        relay.await??;
        duplicate.abort();
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
