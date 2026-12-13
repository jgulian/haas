use std::collections::HashMap;
use std::future::pending;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use checkpoint_queue::CheckpointedSender;
use clap::Args;
use file_store::FileStore;
use futures_util::stream::FuturesUnordered;
use futures_util::{Stream, StreamExt};
use instance_config::InstanceConfig;
use machine::{CapabilityMessage, SessionInstance};
use quinn::rustls::pki_types::pem::{self, PemObject};
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time;
use tunnel::Tunnel;
use tunnel::manager::TunnelManager;

use crate::database::checkpoints::CheckpointEvent;
use crate::database::leases::EndReason;
use crate::database::{barriers, checkpoints, leases, reads, workers};
use crate::instance_handle::{InstanceEvent, InstanceHandle};

/// What a worker offers: the instances it runs at once, and how its tunnels to
/// other workers listen and prove who they are. Its fields are also a worker's
/// command-line options.
#[derive(Args)]
pub struct WorkerConfig {
    /// The memory, in GB, the worker has for its Firecracker instances.
    #[arg(long)]
    pub firecracker_memory_gb: usize,
    /// The CPUs the worker has for its Firecracker instances.
    #[arg(long)]
    pub firecracker_cpus: usize,
    /// The memory, in GB, the worker has for its QEMU instances.
    #[arg(long)]
    pub qemu_memory_gb: usize,
    /// The CPUs the worker has for its QEMU instances.
    #[arg(long)]
    pub qemu_cpus: usize,

    // Tunnel arguments
    /// The address the worker's tunnels listen on. Without it, they listen on a
    /// free port of 127.0.0.1.
    #[arg(
        id = "tunnel_address",
        long = "tunnel-address",
        env = "HAAS_TUNNEL_ADDRESS",
        value_name = "ADDRESS"
    )]
    pub address: Option<SocketAddr>,
    /// The PEM file of the certificate every worker's tunnels present and
    /// trust.
    #[arg(
        id = "tunnel_certificate",
        long = "tunnel-certificate",
        env = "HAAS_TUNNEL_CERTIFICATE",
        value_name = "PEM_FILE",
        value_parser = certificate_from_pem_file
    )]
    pub certificate: CertificateDer<'static>,
    /// The PEM file of the tunnel certificate's private key.
    // It's in an `Arc` because clap only parses values it can clone, and rustls's keys aren't
    // `Clone`.
    #[arg(
        id = "tunnel_key",
        long = "tunnel-key",
        env = "HAAS_TUNNEL_KEY",
        value_name = "PEM_FILE",
        value_parser = key_from_pem_file
    )]
    pub key: Arc<PrivateKeyDer<'static>>,
}

/// Reads [`WorkerConfig::certificate`] from the PEM file at `path`, for clap.
fn certificate_from_pem_file(path: &str) -> Result<CertificateDer<'static>, pem::Error> {
    CertificateDer::from_pem_file(path)
}

/// Reads [`WorkerConfig::key`] from the PEM file at `path`, for clap.
fn key_from_pem_file(path: &str) -> Result<Arc<PrivateKeyDer<'static>>, pem::Error> {
    PrivateKeyDer::from_pem_file(path).map(Arc::new)
}

/// Registers a worker that offers `config` and runs it in the task it gives.
/// The worker sends its instances' commands on the channel it gives, and after
/// each commit or restore it deletes the checkpoints no one uses again from
/// `file_store`, where its instances keep their checkpoints.
pub async fn register_worker<F: FileStore + 'static>(
    pool: &PgPool,
    file_store: Arc<F>,
    config: WorkerConfig,
) -> (mpsc::Receiver<InstanceCommand>, JoinHandle<()>) {
    crate::database::create_tables(pool).await;
    tunnel::create_tables(pool).await;
    let tunnels = TunnelManager::bind(config.address, &config.certificate, &config.key);
    let worker = workers::register_worker(pool, &config, &tunnels.address().to_string()).await;
    let free_leases = leases::listen_for_free_leases(pool).await;
    let checkpoint_events = checkpoints::listen_for_checkpoint_events(pool).await;
    let (commands_sender, commands) = mpsc::channel(1);
    let task = tokio::spawn(run_worker(
        pool.clone(),
        file_store,
        worker,
        tunnels,
        free_leases,
        checkpoint_events,
        commands_sender,
    ));

    (commands, task)
}

/// How often a worker renews every lease it holds, well within
/// `LEASE_DURATION`, so an instance that runs longer than one lease keeps it.
///
/// DECISION (red-team run): the most straightforward version of the draft
/// renewal in `SPEC.md`'s `renew_lease`. It's a timer, which has to be
/// cleared before it stays.
const LEASE_RENEWAL_PERIOD: Duration = Duration::from_secs(60);

struct LeasedInstance {
    fence: i64,
    to_instance: CheckpointedSender<CapabilityMessage>,
}

async fn run_worker(
    pool: PgPool,
    file_store: Arc<impl FileStore>,
    worker: i64,
    tunnels: TunnelManager,
    mut free_leases: PgListener,
    mut checkpoint_events: impl Stream<Item = CheckpointEvent> + Unpin,
    commands: mpsc::Sender<InstanceCommand>,
) {
    // Unlike the other listeners, it may start after the worker registers: a
    // notification it misses only leaves its checkpoints to the next commit or
    // restore.
    let mut unused_checkpoints = checkpoints::listen_for_unused_checkpoints(&pool).await;
    let (events_sender, mut events) = checkpoint_queue::channel();
    let events_sender = Arc::new(StdMutex::new(events_sender));
    let mut instances = HashMap::new();
    let mut tunnel_cache = HashMap::new();
    let mut lease_renewals = time::interval(LEASE_RENEWAL_PERIOD);

    if !take_free_leases(
        &pool,
        worker,
        &tunnels,
        &mut tunnel_cache,
        &commands,
        &events_sender,
        &mut instances,
    )
    .await
    {
        return;
    }

    loop {
        tokio::select! {
                free_lease = free_leases.recv() => {
                    free_lease.expect("Postgres is reachable");
                    if !take_free_leases(
            &pool,
            worker,
            &tunnels,
            &mut tunnel_cache,
            &commands,
            &events_sender,
            &mut instances,
        )
        .await {
                        return;
                    }
                }
                unused_checkpoint = unused_checkpoints.recv() => {
                    unused_checkpoint.expect("Postgres is reachable");
                    checkpoints::delete_unused_checkpoints(&pool, &*file_store).await;
                }
                Some(checkpoint_event) = checkpoint_events.next() => {
                    if !handle_checkpoint_event(
                        checkpoint_event,
                        &mut instances,
                        &mut tunnel_cache,
                        &commands,
                    ).await {
                        return;
                    }
                }
                Some(event) = events.receive() => {
                    if !handle_instance_event(
                        event,
                        &pool,
                        &tunnels,
                        &mut instances,
                        &mut tunnel_cache,
                        &commands,
                    ).await {
                        return;
                    }
                }
                (instance, message) = receive(&mut tunnel_cache) => {
                    if let Some(leased) = instances.get_mut(&instance) {
                        leased.to_instance.send(message);
                    }
                }
                _ = lease_renewals.tick() => {
                    if !renew_leases(&pool, &mut instances, &mut tunnel_cache, &commands).await {
                        return;
                    }
                }
                () = commands.closed() => return,
            }
    }
}

async fn handle_checkpoint_event(
    event: CheckpointEvent,
    instances: &mut HashMap<SessionInstance, LeasedInstance>,
    tunnel_cache: &mut HashMap<(SessionInstance, usize), Tunnel>,
    commands: &mpsc::Sender<InstanceCommand>,
) -> bool {
    let session = event.session();
    let session_instances: Vec<SessionInstance> = instances
        .keys()
        .filter(|instance| instance.session == session)
        .copied()
        .collect();

    match event {
        CheckpointEvent::Requested {
            barrier,
            file_store_base_location,
            ..
        } => {
            for instance in session_instances {
                let checkpoint_root = checkpoints::instance_checkpoint_root(
                    &file_store_base_location,
                    instance.id as i64,
                );
                let command = InstanceCommand::PauseAndSave {
                    instance,
                    checkpoint_root,
                    barrier,
                };
                if commands.send(command).await.is_err() {
                    return false;
                }
            }
        }
        CheckpointEvent::Revoked { .. } => {
            for instance in session_instances {
                if !relinquish_instance(instance, instances, tunnel_cache, commands).await {
                    return false;
                }
            }
        }
        CheckpointEvent::BarrierRelease { frozen: true, .. } => {
            for instance in session_instances {
                if !relinquish_instance(instance, instances, tunnel_cache, commands).await {
                    return false;
                }
            }
        }
        CheckpointEvent::BarrierRelease {
            frozen: false,
            checkpoint,
            ..
        } => {
            for instance in session_instances {
                let command = InstanceCommand::Run {
                    instance,
                    checkpoint,
                };
                if commands.send(command).await.is_err() {
                    return false;
                }
            }
        }
    }

    true
}

/// Handles `event` from the instance of a lease the worker holds. An event of a
/// lease it no longer holds, which an instance that is stopping can still send
/// after the instance was leased again, is dropped.
async fn handle_instance_event(
    event: InstanceEvent,
    pool: &PgPool,
    tunnels: &TunnelManager,
    instances: &mut HashMap<SessionInstance, LeasedInstance>,
    tunnel_cache: &mut HashMap<(SessionInstance, usize), Tunnel>,
    commands: &mpsc::Sender<InstanceCommand>,
) -> bool {
    match event {
        InstanceEvent::RequestCheckpoint {
            instance,
            fence,
            frozen,
            fault,
        } => {
            if !holds_lease(instances, instance, fence) {
                return true;
            }
            let requested = checkpoints::request_checkpoint_for_lease(
                pool,
                instance,
                fence,
                frozen,
                fault.as_deref(),
            )
            .await;
            if requested.is_none() {
                return relinquish_instance(instance, instances, tunnel_cache, commands).await;
            }
        }
        InstanceEvent::Send {
            instance,
            fence,
            message,
        } => {
            if !holds_lease(instances, instance, fence) {
                return true;
            }
            if !leases::has_active_lease(pool, instance, fence).await {
                return relinquish_instance(instance, instances, tunnel_cache, commands).await;
            }
            send(pool, tunnels, tunnel_cache, instance, message).await;
        }
        InstanceEvent::BarrierReached {
            instance,
            fence,
            barrier,
            kind,
        } => {
            if !holds_lease(instances, instance, fence) {
                return true;
            }
            if !barriers::reach_barrier(pool, instance, fence, barrier, kind).await {
                leases::end_lease(pool, instance, fence, &EndReason::Lost).await;
                return relinquish_instance(instance, instances, tunnel_cache, commands).await;
            }
        }
        InstanceEvent::BarrierFailed {
            instance,
            fence,
            reason,
        } => {
            if !holds_lease(instances, instance, fence) {
                return true;
            }
            if !barriers::fail_barrier(pool, instance, fence, &reason).await {
                return relinquish_instance(instance, instances, tunnel_cache, commands).await;
            }
        }
    }

    true
}

/// Renews the lease on each of `instances`, as [`leases::renew_lease`] does,
/// and relinquishes each instance whose lease is no longer active. Returns
/// false once the instances' commands can't be sent.
async fn renew_leases(
    pool: &PgPool,
    instances: &mut HashMap<SessionInstance, LeasedInstance>,
    tunnel_cache: &mut HashMap<(SessionInstance, usize), Tunnel>,
    commands: &mpsc::Sender<InstanceCommand>,
) -> bool {
    let held: Vec<(SessionInstance, i64)> = instances
        .iter()
        .map(|(&instance, leased)| (instance, leased.fence))
        .collect();

    for (instance, fence) in held {
        let renewed = leases::renew_lease(pool, instance, fence).await;
        if !renewed && !relinquish_instance(instance, instances, tunnel_cache, commands).await {
            return false;
        }
    }

    true
}

/// Whether `instances` holds the lease on `instance` whose fence is `fence`.
fn holds_lease(
    instances: &HashMap<SessionInstance, LeasedInstance>,
    instance: SessionInstance,
    fence: i64,
) -> bool {
    instances
        .get(&instance)
        .is_some_and(|leased| leased.fence == fence)
}

async fn relinquish_instance(
    instance: SessionInstance,
    instances: &mut HashMap<SessionInstance, LeasedInstance>,
    tunnel_cache: &mut HashMap<(SessionInstance, usize), Tunnel>,
    commands: &mpsc::Sender<InstanceCommand>,
) -> bool {
    instances.remove(&instance);
    tunnel_cache.retain(|&(local, _), _| local != instance);

    commands
        .send(InstanceCommand::Stop { instance })
        .await
        .is_ok()
}

fn tunnel_name(session: i64, a: usize, b: usize) -> String {
    let (first, second) = if a <= b { (a, b) } else { (b, a) };

    format!("{session}/{first}-{second}")
}

/// `instance`'s end of its tunnel to the instance `other_instance` names in
/// its session, opened unless `tunnel_cache` holds it.
async fn get_or_open_tunnel<'a>(
    pool: &PgPool,
    tunnels: &TunnelManager,
    tunnel_cache: &'a mut HashMap<(SessionInstance, usize), Tunnel>,
    instance: SessionInstance,
    other_instance: usize,
) -> &'a mut Tunnel {
    let key = (instance, other_instance);
    if !tunnel_cache.contains_key(&key) {
        let name = tunnel_name(instance.session, instance.id, other_instance);
        let tunnel = tunnels
            .open_tunnel(pool, instance.id as i64, &name, None)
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
    tunnel_cache: &mut HashMap<(SessionInstance, usize), Tunnel>,
    instance: SessionInstance,
    message: CapabilityMessage,
) {
    let other_instance = message.to.machine;
    let tunnel = get_or_open_tunnel(pool, tunnels, tunnel_cache, instance, other_instance).await;
    let value = rmpv::ext::to_value(message).expect("CapabilityMessage serializes to msgpack");
    tunnel.to_other_end.send(value);
}

async fn receive(
    tunnel_cache: &mut HashMap<(SessionInstance, usize), Tunnel>,
) -> (SessionInstance, CapabilityMessage) {
    if tunnel_cache.is_empty() {
        return pending().await;
    }

    let mut receives: FuturesUnordered<_> = tunnel_cache
        .iter_mut()
        .map(|(&(instance, _), tunnel)| async move {
            let value = tunnel.from_other_end.receive().await?;
            let message =
                rmpv::ext::from_value(value).expect("A tunnel carries CapabilityMessage values");

            Some((instance, message))
        })
        .collect();

    while let Some(received) = receives.next().await {
        if let Some(received) = received {
            return received;
        }
    }

    pending().await
}

/// Takes every free lease for `worker` and starts its instance. Each instance's
/// end of its tunnel to every other instance of its session is opened here, so
/// an instance that never sends first still receives what the others send it.
async fn take_free_leases(
    pool: &PgPool,
    worker: i64,
    tunnels: &TunnelManager,
    tunnel_cache: &mut HashMap<(SessionInstance, usize), Tunnel>,
    commands: &mpsc::Sender<InstanceCommand>,
    events: &Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
    instances: &mut HashMap<SessionInstance, LeasedInstance>,
) -> bool {
    while let Some(taken) = leases::take_lease(pool, worker).await {
        let instance = taken.instance;
        let config = reads::instance_config(pool, instance).await;
        let checkpoint_root = reads::recovery_line(pool, instance.session)
            .await
            .map(|line| {
                checkpoints::instance_checkpoint_root(
                    &line.file_store_base_location,
                    instance.id as i64,
                )
            });
        for other_instance in
            reads::other_instances(pool, instance.session, instance.id as i64).await
        {
            get_or_open_tunnel(
                pool,
                tunnels,
                tunnel_cache,
                instance,
                other_instance as usize,
            )
            .await;
        }
        let (to_instance, incoming) = checkpoint_queue::channel();
        instances.insert(
            instance,
            LeasedInstance {
                fence: taken.fence,
                to_instance,
            },
        );
        let command = InstanceCommand::Start {
            instance,
            config,
            checkpoint_root,
            handle: InstanceHandle::new(instance, taken.fence, Arc::clone(events), incoming),
            barrier: taken.barrier,
        };
        if commands.send(command).await.is_err() {
            return false;
        }
    }

    true
}

pub enum InstanceCommand {
    Start {
        instance: SessionInstance,
        config: InstanceConfig,
        checkpoint_root: Option<String>,
        handle: InstanceHandle,
        /// The barrier the instance reaches once it is created or restored, to
        /// pass to [`InstanceHandle::barrier_reached`].
        barrier: i64,
    },
    Run {
        instance: SessionInstance,
        /// The checkpoint the session runs on from: the one the instance just
        /// saved into, or the one it was started from. `None` if the session
        /// has none.
        checkpoint: Option<i64>,
    },
    PauseAndSave {
        instance: SessionInstance,
        checkpoint_root: String,
        /// The barrier the instance reaches once it is saved, to pass to
        /// [`InstanceHandle::barrier_reached`].
        barrier: i64,
    },
    Stop {
        instance: SessionInstance,
    },
}
