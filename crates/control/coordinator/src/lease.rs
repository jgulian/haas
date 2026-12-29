use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use checkpoint_queue::CheckpointedSender;
use clap::Args;
use file_store::FileStore;
use futures_util::{Stream, StreamExt};
use instance_config::InstanceConfig;
use machine::SessionInstance;
use quinn::rustls::pki_types::pem::{self, PemObject};
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time;
use tunnel::manager::TunnelManager;

use crate::database::checkpoints::CheckpointEvent;
use crate::database::leases::EndReason;
use crate::database::{barriers, checkpoints, leases, reads, workers};
use crate::instance_handle::{self, InstanceEvent, InstanceHandle};

/// A lease on `instance`. Its fence is raised each time the instance is leased
/// and each time a lease is revoked, so it tells apart the runs of one
/// instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Lease {
    pub instance: SessionInstance,
    pub fence: i64,
}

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
    // The leases the worker holds, each with its session's barrier when it was
    // taken.
    let mut held_leases = HashMap::new();
    let mut lease_renewals = time::interval(LEASE_RENEWAL_PERIOD);

    if !take_free_leases(
        &pool,
        &*file_store,
        worker,
        &tunnels,
        &commands,
        &events_sender,
        &mut held_leases,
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
            &*file_store,
            worker,
            &tunnels,
            &commands,
            &events_sender,
            &mut held_leases,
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
                        &mut held_leases,
                        &commands,
                    ).await {
                        return;
                    }
                }
                Some(event) = events.receive() => {
                    if !handle_instance_event(
                        event,
                        &pool,
                        &mut held_leases,
                        &commands,
                    ).await {
                        return;
                    }
                }
                _ = lease_renewals.tick() => {
                    if !renew_leases(&pool, &mut held_leases, &commands).await {
                        return;
                    }
                }
                () = commands.closed() => return,
            }
    }
}

/// Gives the instances of `event`'s session their command for it. An instance
/// whose lease was taken at a later barrier than `event`'s gets none: `event`
/// is about an earlier run, and comes late, since the worker hears of free
/// leases apart from checkpoint events.
async fn handle_checkpoint_event(
    event: CheckpointEvent,
    held_leases: &mut HashMap<Lease, i64>,
    commands: &mpsc::Sender<InstanceCommand>,
) -> bool {
    let session = event.session();
    let barrier = event.barrier();
    let session_leases: Vec<Lease> = held_leases
        .iter()
        .filter(|&(lease, &taken_at)| lease.instance.session == session && taken_at <= barrier)
        .map(|(&lease, _)| lease)
        .collect();

    match event {
        CheckpointEvent::Requested {
            barrier,
            file_store_base_location,
            ..
        } => {
            for lease in session_leases {
                let checkpoint_root = checkpoints::instance_checkpoint_root(
                    &file_store_base_location,
                    lease.instance.id as i64,
                );
                let command = InstanceCommand::PauseAndSave {
                    lease,
                    checkpoint_root,
                    barrier,
                };
                if commands.send(command).await.is_err() {
                    return false;
                }
            }
        }
        CheckpointEvent::Revoked { .. } => {
            for lease in session_leases {
                if !relinquish_instance(lease, held_leases, commands).await {
                    return false;
                }
            }
        }
        CheckpointEvent::BarrierRelease { frozen: true, .. } => {
            for lease in session_leases {
                if !relinquish_instance(lease, held_leases, commands).await {
                    return false;
                }
            }
        }
        CheckpointEvent::BarrierRelease {
            frozen: false,
            checkpoint,
            ..
        } => {
            for lease in session_leases {
                let command = InstanceCommand::Run { lease, checkpoint };
                if commands.send(command).await.is_err() {
                    return false;
                }
            }
        }
    }

    true
}

/// Handles `event` from the instance of a lease the worker holds. An event of a
/// lease it no longer holds, which an instance that is stopping can still send,
/// is dropped.
async fn handle_instance_event(
    event: InstanceEvent,
    pool: &PgPool,
    held_leases: &mut HashMap<Lease, i64>,
    commands: &mpsc::Sender<InstanceCommand>,
) -> bool {
    match event {
        InstanceEvent::RequestCheckpoint {
            lease,
            frozen,
            fault,
        } => {
            if !held_leases.contains_key(&lease) {
                return true;
            }
            let requested =
                checkpoints::request_checkpoint_for_lease(pool, lease, frozen, fault.as_deref())
                    .await;
            if requested.is_none() {
                return relinquish_instance(lease, held_leases, commands).await;
            }
        }
        InstanceEvent::BarrierReached {
            lease,
            barrier,
            kind,
        } => {
            if !held_leases.contains_key(&lease) {
                return true;
            }
            if !barriers::reach_barrier(pool, lease, barrier, kind).await {
                leases::end_lease(pool, lease, &EndReason::Lost).await;
                return relinquish_instance(lease, held_leases, commands).await;
            }
        }
        InstanceEvent::BarrierFailed { lease, reason } => {
            if !held_leases.contains_key(&lease) {
                return true;
            }
            if !barriers::fail_barrier(pool, lease, &reason).await {
                return relinquish_instance(lease, held_leases, commands).await;
            }
        }
    }

    true
}

/// Renews each of `held_leases`, as [`leases::renew_lease`] does, and
/// relinquishes the instance of each lease that is no longer active. Returns
/// false once the instances' commands can't be sent.
async fn renew_leases(
    pool: &PgPool,
    held_leases: &mut HashMap<Lease, i64>,
    commands: &mpsc::Sender<InstanceCommand>,
) -> bool {
    let leases_to_renew: Vec<Lease> = held_leases.keys().copied().collect();

    for lease in leases_to_renew {
        let renewed = leases::renew_lease(pool, lease).await;
        if !renewed && !relinquish_instance(lease, held_leases, commands).await {
            return false;
        }
    }

    true
}

async fn relinquish_instance(
    lease: Lease,
    held_leases: &mut HashMap<Lease, i64>,
    commands: &mpsc::Sender<InstanceCommand>,
) -> bool {
    held_leases.remove(&lease);

    commands.send(InstanceCommand::Stop { lease }).await.is_ok()
}

/// The name of the tunnel between the instances `a` and `b` of `session`, for
/// the leases taken at `barrier`. Leases of a later start open their own, so an
/// instance that's still stopping never shares one with them.
fn tunnel_name(session: i64, barrier: i64, a: usize, b: usize) -> String {
    let (first, second) = if a <= b { (a, b) } else { (b, a) };

    format!("{session}/{barrier}/{first}-{second}")
}

/// Takes every free lease for `worker` and starts its instance. Each instance's
/// end of its tunnel to every other instance of its session is opened here,
/// from the checkpoint in `file_store` its session runs on from, if it has one.
/// An instance whose saved tunnels can't be fetched faults its session.
async fn take_free_leases(
    pool: &PgPool,
    file_store: &impl FileStore,
    worker: i64,
    tunnels: &TunnelManager,
    commands: &mpsc::Sender<InstanceCommand>,
    events: &Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
    held_leases: &mut HashMap<Lease, i64>,
) -> bool {
    while let Some(taken) = leases::take_lease(pool, worker).await {
        let instance = taken.lease.instance;
        let config = reads::instance_config(pool, instance).await;
        let checkpoint_root = reads::recovery_line(pool, instance.session)
            .await
            .map(|line| {
                checkpoints::instance_checkpoint_root(
                    &line.file_store_base_location,
                    instance.id as i64,
                )
            });
        let mut saved_tunnels = match &checkpoint_root {
            Some(checkpoint_root) => {
                match instance_handle::fetch_saved_tunnels(checkpoint_root, file_store).await {
                    Ok(saved_tunnels) => saved_tunnels,
                    Err(fault) => {
                        barriers::fail_barrier(pool, taken.lease, &format!("{fault:?}")).await;
                        continue;
                    }
                }
            }
            None => HashMap::new(),
        };
        let mut instance_tunnels = HashMap::new();
        for other_instance in
            reads::other_instances(pool, instance.session, instance.id as i64).await
        {
            let other_instance = other_instance as usize;
            let name = tunnel_name(instance.session, taken.barrier, instance.id, other_instance);
            let tunnel = tunnels
                .open_tunnel(
                    pool,
                    instance.id as i64,
                    &name,
                    saved_tunnels.remove(&other_instance),
                )
                .await
                .expect("Each pair of instances opens one tunnel");
            instance_tunnels.insert(other_instance, tunnel);
        }
        held_leases.insert(taken.lease, taken.barrier);
        let command = InstanceCommand::Start {
            lease: taken.lease,
            config,
            checkpoint_root,
            handle: InstanceHandle::new(taken.lease, Arc::clone(events), instance_tunnels),
            barrier: taken.barrier,
        };
        if commands.send(command).await.is_err() {
            return false;
        }
    }

    true
}

/// What a worker is to do with the instance of one of its leases.
pub enum InstanceCommand {
    Start {
        lease: Lease,
        config: InstanceConfig,
        checkpoint_root: Option<String>,
        handle: InstanceHandle,
        /// The barrier the instance reaches once it is created or restored, to
        /// pass to [`InstanceHandle::barrier_reached`].
        barrier: i64,
    },
    Run {
        lease: Lease,
        /// The checkpoint the session runs on from: the one the instance just
        /// saved into, or the one it was started from. `None` if the session
        /// has none.
        checkpoint: Option<i64>,
    },
    PauseAndSave {
        lease: Lease,
        checkpoint_root: String,
        /// The barrier the instance reaches once it is saved, to pass to
        /// [`InstanceHandle::barrier_reached`].
        barrier: i64,
    },
    Stop {
        lease: Lease,
    },
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::num::{NonZeroU16, NonZeroU32};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use file_store::local::LocalFileStore;
    use futures_util::future::join_all;
    use instance_config::VmConfig;
    use machine::{CapabilityAddress, CapabilityMessage, Coordinator, SessionInstance};
    use rmpv::Value;
    use sqlx::PgPool;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use super::{InstanceCommand, Lease, WorkerConfig};
    use crate::database::checkpoints::CheckpointEvent;
    use crate::{BarrierKind, CoordinatorClient, InstanceHandle};
    use testing::TestDatabase;

    /// Starts both instances of the session just unfrozen, and gives their
    /// handles in the order of their IDs once they're to run.
    async fn start_both(
        commands: &mut mpsc::Receiver<InstanceCommand>,
    ) -> (InstanceHandle, InstanceHandle) {
        let mut handles = Vec::new();
        for _ in 0..2 {
            let Some(InstanceCommand::Start {
                handle, barrier, ..
            }) = commands.recv().await
            else {
                panic!("Both instances are started first");
            };
            handle.barrier_reached(barrier, BarrierKind::Start);
            handles.push(handle);
        }
        for _ in 0..2 {
            let command = commands.recv().await;
            assert!(matches!(command, Some(InstanceCommand::Run { .. })));
        }
        let second = handles.pop().unwrap();

        (handles.pop().unwrap(), second)
    }

    /// Saves the tunnels of both instances, given in the order of their IDs, into
    /// the checkpoint they're told to save into, and has them reach its barrier.
    async fn save_both(
        commands: &mut mpsc::Receiver<InstanceCommand>,
        first: &mut InstanceHandle,
        second: &mut InstanceHandle,
        file_store: &LocalFileStore,
    ) {
        let mut saves = BTreeMap::new();
        for _ in 0..2 {
            let Some(InstanceCommand::PauseAndSave {
                lease,
                checkpoint_root,
                barrier,
            }) = commands.recv().await
            else {
                panic!("Both instances are told to save");
            };
            saves.insert(lease.instance.id, (checkpoint_root, barrier));
        }

        let saving = saves.values().zip([first, second]);
        join_all(saving.map(async |((checkpoint_root, barrier), handle)| {
            handle
                .checkpoint_tunnels(checkpoint_root, file_store)
                .await
                .unwrap();
            handle.barrier_reached(*barrier, BarrierKind::PauseAndSave);
        }))
        .await;
    }

    #[tokio::test]
    async fn a_message_on_its_way_at_a_checkpoint_is_received_after_a_restore() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        let (certificate, key) = testing::tunnel_certificate();
        let scratch = testing::scratch();
        let file_store = Arc::new(LocalFileStore::open(scratch.path().join("file-store")));
        let config = WorkerConfig {
            firecracker_memory_gb: 0,
            firecracker_cpus: 0,
            qemu_memory_gb: 2,
            qemu_cpus: 2,
            address: None,
            certificate,
            key: key.into(),
        };
        let (mut commands, _worker) =
            super::register_worker(&pool, Arc::clone(&file_store), config).await;
        let client = CoordinatorClient::new(pool).await;
        let session = client.create_session().await;
        let vm = VmConfig::Qemu {
            image: PathBuf::from("/images/alpine"),
            resources: qemu::Resources {
                cpus: NonZeroU16::MIN,
                memory_mib: NonZeroU32::new(1024).unwrap(),
                disk_gib: NonZeroU32::MIN,
            },
            upload: None,
        };
        let sender = client.add_instance(session, vm.clone()).await.unwrap();
        let receiver = client.add_instance(session, vm).await.unwrap();
        let address = |machine| CapabilityAddress {
            machine,
            name: "test".to_owned(),
        };
        let message = CapabilityMessage {
            from: address(sender as usize),
            to: address(receiver as usize),
            value: Value::from("hello"),
        };

        // Execution
        client.unfreeze_session(session).await.unwrap();
        let (mut first, mut second) = start_both(&mut commands).await;
        first.send(message.clone());
        client.checkpoint_session(session, true).await.unwrap();
        save_both(&mut commands, &mut first, &mut second, &file_store).await;
        for _ in 0..2 {
            let command = commands.recv().await;
            assert!(matches!(command, Some(InstanceCommand::Stop { .. })));
        }

        client.unfreeze_session(session).await.unwrap();
        let (_first, mut second) = start_both(&mut commands).await;
        let received = timeout(Duration::from_secs(5), second.receive()).await;

        // Checks
        assert_eq!(received, Ok(message));
    }

    #[tokio::test]
    async fn a_revocation_that_comes_late_stops_only_the_run_it_revoked() {
        // Setup
        let instance = SessionInstance { session: 1, id: 1 };
        let revoked = Lease { instance, fence: 1 };
        let taken_since = Lease { instance, fence: 3 };
        let mut held_leases = HashMap::from([(revoked, 1), (taken_since, 2)]);
        let (commands_sender, mut commands) = mpsc::channel(2);
        let revocation = CheckpointEvent::Revoked {
            session: 1,
            barrier: 1,
        };

        // Execution
        super::handle_checkpoint_event(revocation, &mut held_leases, &commands_sender).await;

        // Checks
        let command = commands.try_recv();
        assert!(matches!(command, Ok(InstanceCommand::Stop { lease }) if lease == revoked));
        assert_eq!(held_leases, HashMap::from([(taken_since, 2)]));
    }
}
