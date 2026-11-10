//! How the API, workspaces and agents coordinate, through the database and over direct channels:
//! which workers are registered, who holds each workspace and agent, the messages between them, the
//! signal each commit sends, the coordinated checkpoint, and the workspace clock. The API, the
//! workspace service and the harness reach those tables and channels only through it.
//!
//! Note: Every service uses it the same way. How each fits it into its own loop is left to that
//! service.

#[cfg(test)]
mod tests;

pub(crate) mod checkpoint;
pub(crate) mod leasing;
pub(crate) mod registry;
pub(crate) mod transport;

use std::{env, net::SocketAddr};

use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use sqlx::postgres::PgConnectOptions;

use registry::{WorkerHandle, WorkerKind};

use crate::{
    service::tunnel::{Tunnel, manager::TunnelManager},
    storage::database::{self, Database},
};

/// What a service holds to reach the coordinator's tables.
pub(crate) struct Coordinator {
    database: Database,
    tunnels: TunnelManager,
}

impl Coordinator {
    pub(crate) async fn from_env() -> Coordinator {
        let address = env::var("HAAS_COORDINATOR_ADDRESS").ok().map(|address| {
            address
                .parse()
                .expect("HAAS_COORDINATOR_ADDRESS is a socket address")
        });
        let certificate = CertificateDer::from_pem_file(
            env::var("HAAS_TUNNEL_CERTIFICATE")
                .expect("HAAS_TUNNEL_CERTIFICATE names the tunnel certificate's PEM file"),
        )
        .expect("HAAS_TUNNEL_CERTIFICATE is a PEM certificate");
        let key = PrivateKeyDer::from_pem_file(
            env::var("HAAS_TUNNEL_KEY").expect("HAAS_TUNNEL_KEY names the tunnel key's PEM file"),
        )
        .expect("HAAS_TUNNEL_KEY is a PEM private key");

        Coordinator::connect(
            database::connect_options_from_env(),
            address,
            &certificate,
            &key,
        )
        .await
    }

    pub(crate) async fn connect(
        connect_options: PgConnectOptions,
        address: Option<SocketAddr>,
        certificate: &CertificateDer<'static>,
        key: &PrivateKeyDer<'static>,
    ) -> Coordinator {
        let database = Database::connect(connect_options).await;
        let tunnels = TunnelManager::bind(address, certificate, key);

        Coordinator { database, tunnels }
    }

    pub(crate) async fn register(&self, kind: WorkerKind) -> WorkerHandle {
        let address = self.tunnels.address();
        let worker = self
            .database
            .register_worker(kind, &address.to_string())
            .await;

        WorkerHandle::new(self.database.clone(), self.tunnels.clone(), worker, kind)
    }

    pub(crate) async fn open_tunnel(&self, session: i64, name: &str) -> Option<Tunnel> {
        self.tunnels
            .open_to_first_end(&self.database, session, name)
            .await
    }
}
