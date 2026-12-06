use std::collections::HashMap;
use std::future::pending;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::SystemTime;

use checkpoint_queue::CheckpointedSender;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use instance_config::InstanceConfig;
use machine::CapabilityMessage;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tunnel::Tunnel;
use tunnel::manager::TunnelManager;

use crate::database::leases::EndReason;
use crate::database::{checkpoints, leases, reads, workers};
use crate::instance_handle::{InstanceEvent, InstanceHandle};

pub struct WorkerConfig {
    pub firecracker_instances: usize,
    pub qemu_memory_gb: usize,
    pub qemu_cpus: usize,

    // Tunnel arguments
    pub address: Option<SocketAddr>,
    pub certificate: CertificateDer<'static>,
    pub key: PrivateKeyDer<'static>,
}

pub async fn register_worker(
    pool: &PgPool,
    config: WorkerConfig,
) -> (mpsc::Receiver<InstanceCommand>, JoinHandle<()>) {
    crate::database::create_tables(pool).await;
    tunnel::create_tables(pool).await;
    let tunnels = TunnelManager::bind(config.address, &config.certificate, &config.key);
    let worker = workers::register_worker(pool, &config, &tunnels.address().to_string()).await;
    let free_leases = leases::listen_for_free_leases(pool).await;
    let (commands_sender, commands) = mpsc::channel(1);
    let task = tokio::spawn(run_worker(
        pool.clone(),
        worker,
        tunnels,
        free_leases,
        commands_sender,
    ));

    (commands, task)
}

struct LeasedInstance {
    session: i64,
    fence: i64,
    to_instance: CheckpointedSender<CapabilityMessage>,
}

async fn run_worker(
    pool: PgPool,
    worker: i64,
    tunnels: TunnelManager,
    mut free_leases: PgListener,
    commands: mpsc::Sender<InstanceCommand>,
) {
    let (events_sender, mut events) = checkpoint_queue::channel();
    let events_sender = Arc::new(StdMutex::new(events_sender));
    let mut instances = HashMap::new();
    let mut tunnel_cache = HashMap::new();

    if !take_free_leases(&pool, worker, &commands, &events_sender, &mut instances).await {
        return;
    }

    loop {
        tokio::select! {
            free_lease = free_leases.recv() => {
                free_lease.expect("Postgres is reachable");
                if !take_free_leases(&pool, worker, &commands, &events_sender, &mut instances).await {
                    return;
                }
            }
            Some(event) = events.receive() => {
                match event {
                    InstanceEvent::RequestCheckpoint {
                        instance_id,
                        frozen,
                    } => {
                        if let Some(instance) = instances.get(&instance_id) {
                            checkpoints::request_checkpoint(&pool, instance.session, frozen).await;
                        }
                    }
                    InstanceEvent::Fault {
                        instance_id,
                        reason,
                    } => {
                        if let Some(instance) = instances.remove(&instance_id) {
                            tunnel_cache.retain(|&(local, _), _| local != instance_id);
                            leases::end_lease(
                                &pool,
                                instance_id as i64,
                                instance.fence,
                                &EndReason::Faulted(reason),
                            )
                            .await;
                        }
                    }
                    InstanceEvent::Send {
                        instance_id,
                        message,
                    } => {
                        if let Some(instance) = instances.get(&instance_id) {
                            send(
                                &pool,
                                &tunnels,
                                &mut tunnel_cache,
                                instance.session,
                                instance_id,
                                message,
                            )
                            .await;
                        }
                    }
                }
            }
            (instance_id, message) = receive(&mut tunnel_cache) => {
                if let Some(instance) = instances.get_mut(&instance_id) {
                    instance.to_instance.send(message);
                }
            }
            () = commands.closed() => return,
        }
    }
}

fn tunnel_name(session: i64, a: usize, b: usize) -> String {
    let (first, second) = if a <= b { (a, b) } else { (b, a) };

    format!("{session}/{first}-{second}")
}

async fn get_or_open_tunnel<'a>(
    pool: &PgPool,
    tunnels: &TunnelManager,
    tunnel_cache: &'a mut HashMap<(usize, usize), Tunnel>,
    session: i64,
    instance_id: usize,
    other_instance: usize,
) -> &'a mut Tunnel {
    let key = (instance_id, other_instance);
    if !tunnel_cache.contains_key(&key) {
        let name = tunnel_name(session, instance_id, other_instance);
        let tunnel = tunnels
            .open_tunnel(pool, instance_id as i64, &name, None)
            .await
            .expect("Each pair of instances opens one tunnel");
        tunnel_cache.insert(key, tunnel);
    }

    tunnel_cache
        .get_mut(&key)
        .expect("Tunnel was just inserted")
}

async fn send(
    pool: &PgPool,
    tunnels: &TunnelManager,
    tunnel_cache: &mut HashMap<(usize, usize), Tunnel>,
    session: i64,
    instance_id: usize,
    message: CapabilityMessage,
) {
    let other_instance = message.to.machine;
    let tunnel = get_or_open_tunnel(
        pool,
        tunnels,
        tunnel_cache,
        session,
        instance_id,
        other_instance,
    )
    .await;
    let value = rmpv::ext::to_value(message).expect("CapabilityMessage serializes to msgpack");
    tunnel.to_other_end.send(value);
}

async fn receive(
    tunnel_cache: &mut HashMap<(usize, usize), Tunnel>,
) -> (usize, CapabilityMessage) {
    if tunnel_cache.is_empty() {
        return pending().await;
    }

    let mut receives: FuturesUnordered<_> = tunnel_cache
        .iter_mut()
        .map(|(&(instance_id, _), tunnel)| async move {
            let value = tunnel.from_other_end.receive().await?;
            let message = rmpv::ext::from_value(value)
                .expect("A tunnel carries CapabilityMessage values");

            Some((instance_id, message))
        })
        .collect();

    while let Some(received) = receives.next().await {
        if let Some(received) = received {
            return received;
        }
    }

    pending().await
}

async fn take_free_leases(
    pool: &PgPool,
    worker: i64,
    commands: &mpsc::Sender<InstanceCommand>,
    events: &Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
    instances: &mut HashMap<usize, LeasedInstance>,
) -> bool {
    while let Some(taken) = leases::take_lease(pool, worker).await {
        let config = reads::instance_config(pool, taken.instance).await;
        let checkpoint_root = reads::recovery_line(pool, taken.session)
            .await
            .map(|line| {
                checkpoints::instance_checkpoint_root(
                    &line.file_store_base_location,
                    taken.instance,
                )
            });
        let instance_id = taken.instance as usize;
        let (to_instance, incoming) = checkpoint_queue::channel();
        instances.insert(
            instance_id,
            LeasedInstance {
                session: taken.session,
                fence: taken.fence,
                to_instance,
            },
        );
        let command = InstanceCommand::Start {
            instance_id,
            config,
            checkpoint_root,
            handle: InstanceHandle::new(instance_id, Arc::clone(events), incoming),
        };
        if commands.send(command).await.is_err() {
            return false;
        }
    }

    true
}

pub enum InstanceCommand {
    Start {
        instance_id: usize,
        config: InstanceConfig,
        checkpoint_root: Option<String>,
        handle: InstanceHandle,
    },
    Run {
        instance_id: usize,
        resume_at: SystemTime,
    },
    PauseAndSave {
        instance_id: usize,
        checkpoint_root: String,
        paused_at: oneshot::Sender<SystemTime>,
    },
    Stop {
        instance_id: usize,
    },
}
