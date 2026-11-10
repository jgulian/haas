use std::{
    collections::HashMap,
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use quinn::{
    ClientConfig, Connection, Endpoint, Incoming, RecvStream, SendStream, ServerConfig,
    crypto::rustls::{QuicClientConfig, QuicServerConfig},
    rustls::{
        self, RootCertStore,
        pki_types::{CertificateDer, PrivateKeyDer},
        server::WebPkiClientVerifier,
    },
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, Sender};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

use super::Tunnel;
use crate::storage::database::Database;

const SERVER_NAME: &str = "haas";

type TunnelEnds = Arc<Mutex<HashMap<(i64, String), Sender<TunnelStreams>>>>;

#[derive(Clone)]
pub(crate) struct TunnelManager {
    endpoint: Endpoint,
    pub(super) connections: Arc<Mutex<HashMap<SocketAddr, Connection>>>,
    tunnel_ends: TunnelEnds,
}

#[derive(Serialize, Deserialize)]
struct Hello {
    session: i64,
    stream: String,
}

pub(super) struct TunnelStreams {
    pub(super) connection: Connection,
    pub(super) send: FramedWrite<SendStream, LengthDelimitedCodec>,
    pub(super) receive: FramedRead<RecvStream, LengthDelimitedCodec>,
}

impl TunnelManager {
    pub(crate) fn bind(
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

    pub(crate) fn address(&self) -> SocketAddr {
        self.endpoint
            .local_addr()
            .expect("A bound endpoint has an address")
    }

    pub(crate) fn listen(&self, session: i64, stream: &str) -> Tunnel {
        let (tunnel_end, connections) = mpsc::channel(1);
        self.tunnel_ends
            .lock()
            .unwrap()
            .insert((session, stream.to_string()), tunnel_end);

        Tunnel::new(connections)
    }

    pub(super) fn open(&self, peer: SocketAddr, session: i64, stream: &str) -> Tunnel {
        let (tunnel_end, connections) = mpsc::channel(1);
        let hello = Hello {
            session,
            stream: stream.to_string(),
        };
        tokio::spawn(dial(self.clone(), peer, hello, tunnel_end));

        Tunnel::new(connections)
    }

    pub(crate) async fn open_to_first_end(
        &self,
        database: &Database,
        session: i64,
        stream: &str,
    ) -> Option<Tunnel> {
        let first_end = database.first_end_address(session, stream).await?;
        let first_end = first_end
            .parse()
            .expect("A worker registers a socket address");

        Some(self.open(first_end, session, stream))
    }

    async fn open_streams(&self, peer: SocketAddr, hello: &Hello) -> io::Result<TunnelStreams> {
        let connection = self.connection_to(peer).await?;
        let (send, receive) = connection.open_bi().await?;
        let mut send = FramedWrite::new(send, LengthDelimitedCodec::new());
        send.send(Bytes::from(
            rmp_serde::to_vec_named(hello).expect("A hello serializes"),
        ))
        .await?;

        Ok(TunnelStreams {
            connection,
            send,
            receive: FramedRead::new(receive, LengthDelimitedCodec::new()),
        })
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
    tunnel_end: Sender<TunnelStreams>,
) {
    while let Ok(streams) = manager.open_streams(peer, &hello).await {
        let connection = streams.connection.clone();
        if tunnel_end.send(streams).await.is_err() {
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
        tokio::spawn(route_tunnel(
            connection.clone(),
            send,
            receive,
            Arc::clone(&tunnel_ends),
        ));
    }
}

async fn route_tunnel(
    connection: Connection,
    send: SendStream,
    receive: RecvStream,
    tunnel_ends: TunnelEnds,
) {
    let mut receive = FramedRead::new(receive, LengthDelimitedCodec::new());
    let Some(Ok(hello)) = receive.next().await else {
        return;
    };
    let hello: Hello =
        rmp_serde::from_slice(&hello).expect("A coordinator's first frame is a hello");
    let tunnel_end = tunnel_ends
        .lock()
        .unwrap()
        .get(&(hello.session, hello.stream))
        .cloned();
    let Some(tunnel_end) = tunnel_end else {
        return;
    };

    let send = FramedWrite::new(send, LengthDelimitedCodec::new());
    let _ = tunnel_end
        .send(TunnelStreams {
            connection,
            send,
            receive,
        })
        .await;
}
