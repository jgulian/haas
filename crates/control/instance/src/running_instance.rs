use std::sync::Arc;

use coordinator::{BarrierKind, InstanceCommand, InstanceHandle};
use file_store::FileStore;
use instance_config::InstanceConfig;
use machine::SessionInstance;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::warn;

use crate::Instance;

type InstanceMessage = (InstanceCommand, Option<oneshot::Receiver<()>>);

/// Handle held by [`crate::manage`] for one spawned instance task.
pub(crate) struct RunningInstance {
    commands: mpsc::UnboundedSender<InstanceMessage>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl RunningInstance {
    /// Spawns a task that creates or restores `instance`, reaches `barrier`
    /// once that is done, and processes commands forwarded to it.
    pub(crate) fn spawn<F: FileStore + 'static>(
        instance: SessionInstance,
        config: InstanceConfig,
        checkpoint_root: Option<String>,
        handle: InstanceHandle,
        barrier: i64,
        file_store: Arc<F>,
    ) -> RunningInstance {
        let (commands, receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(run_instance(
            instance,
            config,
            checkpoint_root,
            handle,
            barrier,
            file_store,
            receiver,
        ));

        RunningInstance {
            commands,
            stop: None,
            task,
        }
    }

    /// Starts running the instance, creating a stop channel that pauses it on
    /// the next control command.
    pub(crate) fn run(&mut self, instance: SessionInstance, command: InstanceCommand) {
        let (stop_tx, stop_rx) = oneshot::channel();
        assert!(
            self.stop.replace(stop_tx).is_none(),
            "Instance {instance:?} is not already running"
        );
        let _ = self.commands.send((command, Some(stop_rx)));
    }

    /// Signals any active run loop to pause and forwards `command` to the
    /// instance task.
    pub(crate) fn pause_and_save(&mut self, command: InstanceCommand) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = self.commands.send((command, None));
    }

    /// Signals any active run loop to stop, closes the command channel, and
    /// waits for the task to finish.
    pub(crate) async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        drop(self.commands);
        self.task
            .await
            .expect("Instance task finishes cleanly on stop");
    }
}

/// Drives a single instance's lifecycle in its own task, receiving commands
/// from [`crate::manage`]. A fault while it creates, restores, or saves the
/// instance fails the barrier, through [`InstanceHandle::barrier_failed`], and
/// ends the task. A fault while it runs requests a frozen checkpoint with the
/// fault, through [`InstanceHandle::request_checkpoint`], and the task saves
/// the instance into it when told to.
async fn run_instance<F: FileStore>(
    session_instance: SessionInstance,
    config: InstanceConfig,
    checkpoint_root: Option<String>,
    mut handle: InstanceHandle,
    barrier: i64,
    file_store: Arc<F>,
    mut commands: mpsc::UnboundedReceiver<InstanceMessage>,
) {
    let started = match checkpoint_root {
        Some(checkpoint_root) => {
            Instance::restore(session_instance, config, &checkpoint_root, &*file_store).await
        }
        None => Instance::create(session_instance, config, &*file_store).await,
    };
    let mut instance = match started {
        Ok(instance) => instance,
        Err(fault) => {
            warn!("Instance {session_instance:?} can't start: {fault:?}");
            handle.barrier_failed(format!("{fault:?}"));
            return;
        }
    };
    handle.barrier_reached(barrier, BarrierKind::Start);

    while let Some((command, stop)) = commands.recv().await {
        match command {
            InstanceCommand::Run { checkpoint, .. } => {
                let stop = stop.expect("Run command carries a stop receiver");
                if let Err(fault) = instance.run(&mut handle, checkpoint, stop).await {
                    warn!("Instance {session_instance:?} faulted while running: {fault:?}");
                    handle.request_checkpoint(true, Some(format!("{fault:?}")));
                }
            }
            InstanceCommand::PauseAndSave {
                checkpoint_root,
                barrier,
                ..
            } => {
                let saved = match instance
                    .checkpoint_and_pause(&checkpoint_root, &*file_store)
                    .await
                {
                    Ok(()) => tokio::select! {
                        saved = handle.checkpoint_tunnels(&checkpoint_root, &*file_store) => saved,
                        // No command comes before the barrier is reached, so the
                        // instance is stopped, and the others may never save.
                        None = commands.recv() => return,
                    },
                    Err(fault) => Err(fault),
                };
                match saved {
                    Ok(()) => handle.barrier_reached(barrier, BarrierKind::PauseAndSave),
                    Err(fault) => {
                        warn!("Instance {session_instance:?} can't be saved: {fault:?}");
                        handle.barrier_failed(format!("{fault:?}"));
                        return;
                    }
                }
            }
            InstanceCommand::Start { .. } | InstanceCommand::Stop { .. } => {
                panic!("Instance {session_instance:?} task only receives Run and PauseAndSave")
            }
        }
    }
}
