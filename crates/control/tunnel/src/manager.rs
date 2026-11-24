use std::collections::HashMap;
use std::future::pending;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use quinn::rustls::server::WebPkiClientVerifier;
use quinn::rustls::{self, RootCertStore};
use quinn::{ClientConfig, Connection, Endpoint, Incoming, RecvStream, SendStream, ServerConfig};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::io::Join;
use tokio::sync::mpsc::{self, Sender};

use super::database::{StreamFull, StreamSide};
use super::{Tunnel, TunnelState, database};

const SERVER_NAME: &str = "haas";

type TunnelEnds = Arc<Mutex<HashMap<String, Sender<TunnelStream>>>>;

/// Both directions of one QUIC stream, as one thing to read and write.
pub(super) type TunnelBytes = Join<RecvStream, SendStream>;

#[derive(Clone)]
pub struct TunnelManager {
    endpoint: Endpoint,
    pub(super) connections: Arc<Mutex<HashMap<SocketAddr, Connection>>>,
    tunnel_ends: TunnelEnds,
}

/// What the opening end starts each stream of a tunnel with, which names the
/// tunnel for the listening end. It crosses as its length in four big-endian
/// bytes, then that many bytes of msgpack.
#[derive(Serialize, Deserialize)]
struct Hello {
    stream: String,
}

impl Hello {
    async fn write(&self, send: &mut SendStream) -> io::Result<()> {
        let hello = rmp_serde::to_vec_named(self).expect("A hello serializes");
        let length = (hello.len() as u32).to_be_bytes();
        send.write_all(&length).await?;
        send.write_all(&hello).await?;

        Ok(())
    }

    /// The hello at the start of `receive`, or nothing if the stream ended
    /// before all of it.
    async fn read(receive: &mut RecvStream) -> Option<Hello> {
        let mut length = [0; 4];
        receive.read_exact(&mut length).await.ok()?;
        let length = u32::from_be_bytes(length) as usize;
        let mut hello = vec![0; length];
        receive.read_exact(&mut hello).await.ok()?;
        let hello = rmp_serde::from_slice(&hello);
        let hello = hello.expect("A coordinator starts a stream with a hello");

        Some(hello)
    }
}

/// One stream of a tunnel, after its hello.
pub(super) struct TunnelStream {
    pub(super) bytes: TunnelBytes,
    /// Done when the other end drops the stream while its connection is still
    /// open, which is how it closes the tunnel. It's never done for a
    /// stream that ends any other way.
    pub(super) dropped_by_other_end: BoxFuture<'static, ()>,
}

impl TunnelStream {
    fn new(send: SendStream, receive: RecvStream) -> TunnelStream {
        let stopped = send.stopped();
        let dropped_by_other_end = async move {
            if !matches!(stopped.await, Ok(Some(_))) {
                pending::<()>().await;
            }
        };

        TunnelStream {
            bytes: tokio::io::join(receive, send),
            dropped_by_other_end: Box::pin(dropped_by_other_end),
        }
    }
}

impl TunnelManager {
    pub fn bind(
        address: Option<SocketAddr>,
        certificate: &CertificateDer<'static>,
        key: &PrivateKeyDer<'static>,
    ) -> TunnelManager {
        let address = address.unwrap_or(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        let mut endpoint = Endpoint::server(server_config(certificate, key), address)
            .expect("The coordinator's address is free");
        endpoint.set_default_client_config(client_config(certificate, key));

        let tunnel_ends = TunnelEnds::default();
        tokio::spawn(accept_connections(
            endpoint.clone(),
            Arc::clone(&tunnel_ends),
        ));

        TunnelManager {
            endpoint,
            connections: Arc::default(),
            tunnel_ends,
        }
    }

    pub fn address(&self) -> SocketAddr {
        self.endpoint
            .local_addr()
            .expect("A bound endpoint has an address")
    }

    /// One end of the tunnel `name`, for `owner`. Whichever owner opens it
    /// first listens for the other, and the second dials the first's
    /// worker.
    pub async fn open_tunnel(
        &self,
        pool: &PgPool,
        owner: i64,
        name: &str,
        state: Option<TunnelState>,
    ) -> Result<Tunnel, StreamFull> {
        let listened = (!self.listens(name)).then(|| self.listen(name));
        let address = self.address().to_string();
        let streams = match database::open_stream(pool, name, owner, &address).await? {
            StreamSide::First => {
                listened.expect("A tunnel's first end is opened once while it's open")
            }
            StreamSide::Second => {
                let first_end = database::first_end_address(pool, name).await;
                let first_end = first_end
                    .parse()
                    .expect("A tunnel manager records its socket address");

                self.open(first_end, name)
            }
        };

        Ok(match state {
            Some(state) => Tunnel::restore(state, streams),
            None => Tunnel::new(streams),
        })
    }

    /// Whether an open end of `stream` listens on this manager. It's the first
    /// end, which the second end dials, so the second end mustn't take its
    /// place when both are opened here.
    fn listens(&self, stream: &str) -> bool {
        self.tunnel_ends
            .lock()
            .unwrap()
            .get(stream)
            .is_some_and(|tunnel_end| !tunnel_end.is_closed())
    }

    pub(super) fn listen(&self, stream: &str) -> mpsc::Receiver<TunnelStream> {
        let (tunnel_end, streams) = mpsc::channel(1);
        self.tunnel_ends
            .lock()
            .unwrap()
            .insert(stream.to_string(), tunnel_end);

        streams
    }

    pub(super) fn open(&self, peer: SocketAddr, stream: &str) -> mpsc::Receiver<TunnelStream> {
        let (tunnel_end, streams) = mpsc::channel(1);
        let hello = Hello {
            stream: stream.to_string(),
        };
        tokio::spawn(dial(self.clone(), peer, hello, tunnel_end));

        streams
    }

    /// A new stream to `peer` that has started with `hello`, and the connection
    /// it's on.
    async fn open_stream(
        &self,
        peer: SocketAddr,
        hello: &Hello,
    ) -> io::Result<(Connection, TunnelStream)> {
        let connection = self.connection_to(peer).await?;
        let (mut send, receive) = connection.open_bi().await?;
        hello.write(&mut send).await?;

        Ok((connection, TunnelStream::new(send, receive)))
    }

    async fn connection_to(&self, peer: SocketAddr) -> io::Result<Connection> {
        if let Some(connection) = self.connections.lock().unwrap().get(&peer)
            && connection.close_reason().is_none()
        {
            return Ok(connection.clone());
        }
        let connection = self
            .endpoint
            .connect(peer, SERVER_NAME)
            .expect("The endpoint has a client config and a valid server name")
            .await?;
        self.connections
            .lock()
            .unwrap()
            .insert(peer, connection.clone());

        Ok(connection)
    }
}

fn server_config(
    certificate: &CertificateDer<'static>,
    key: &PrivateKeyDer<'static>,
) -> ServerConfig {
    let client_verifier = WebPkiClientVerifier::builder(trust(certificate))
        .build()
        .expect("A client verifier builds from one trust anchor");
    let crypto = rustls::ServerConfig::builder()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(vec![certificate.clone()], key.clone_key())
        .expect("The tunnel key belongs to the tunnel certificate");

    ServerConfig::with_crypto(Arc::new(
        QuicServerConfig::try_from(crypto).expect("rustls has QUIC's initial cipher suite"),
    ))
}

fn client_config(
    certificate: &CertificateDer<'static>,
    key: &PrivateKeyDer<'static>,
) -> ClientConfig {
    let crypto = rustls::ClientConfig::builder()
        .with_root_certificates(trust(certificate))
        .with_client_auth_cert(vec![certificate.clone()], key.clone_key())
        .expect("The tunnel key belongs to the tunnel certificate");

    ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(crypto).expect("rustls has QUIC's initial cipher suite"),
    ))
}

fn trust(certificate: &CertificateDer<'static>) -> Arc<RootCertStore> {
    let mut roots = RootCertStore::empty();
    roots
        .add(certificate.clone())
        .expect("The tunnel certificate is a trust anchor");

    Arc::new(roots)
}

async fn dial(
    manager: TunnelManager,
    peer: SocketAddr,
    hello: Hello,
    tunnel_end: Sender<TunnelStream>,
) {
    while let Ok((connection, stream)) = manager.open_stream(peer, &hello).await {
        if tunnel_end.send(stream).await.is_err() {
            return;
        }

        tokio::select! {
            _ = connection.closed() => {}
            () = tunnel_end.closed() => return,
        }
    }
}

async fn accept_connections(endpoint: Endpoint, tunnel_ends: TunnelEnds) {
    while let Some(incoming) = endpoint.accept().await {
        tokio::spawn(accept_tunnels(incoming, Arc::clone(&tunnel_ends)));
    }
}

async fn accept_tunnels(incoming: Incoming, tunnel_ends: TunnelEnds) {
    let Ok(connection) = incoming.await else {
        return;
    };
    while let Ok((send, receive)) = connection.accept_bi().await {
        tokio::spawn(route_tunnel(send, receive, Arc::clone(&tunnel_ends)));
    }
}

async fn route_tunnel(send: SendStream, mut receive: RecvStream, tunnel_ends: TunnelEnds) {
    let Some(hello) = Hello::read(&mut receive).await else {
        return;
    };
    let tunnel_end = tunnel_ends.lock().unwrap().get(&hello.stream).cloned();
    let Some(tunnel_end) = tunnel_end else {
        return;
    };

    let _ = tunnel_end.send(TunnelStream::new(send, receive)).await;
}
