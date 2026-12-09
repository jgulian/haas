use std::sync::Arc;

use coordinator::{InstanceCommand, InstanceHandle};
use file_store::FileStore;
use instance_config::InstanceConfig;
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
    /// Spawns a task that creates or restores `instance_id`, reaches `barrier`
    /// once that is done, and processes commands forwarded to it.
    pub(crate) fn spawn<F: FileStore + 'static>(
        instance_id: usize,
        config: InstanceConfig,
        checkpoint_root: Option<String>,
        handle: InstanceHandle,
        barrier: i64,
        file_store: Arc<F>,
    ) -> RunningInstance {
        let (commands, receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(run_instance(
            instance_id,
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
    pub(crate) fn run(&mut self, instance_id: usize, command: InstanceCommand) {
        let (stop_tx, stop_rx) = oneshot::channel();
        assert!(
            self.stop.replace(stop_tx).is_none(),
            "Instance {instance_id} is not already running"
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
    instance_id: usize,
    config: InstanceConfig,
    checkpoint_root: Option<String>,
    handle: InstanceHandle,
    barrier: i64,
    file_store: Arc<F>,
    mut commands: mpsc::UnboundedReceiver<InstanceMessage>,
) {
    let started = match checkpoint_root {
        Some(checkpoint_root) => {
            Instance::restore(instance_id, config, &checkpoint_root, &*file_store).await
        }
        None => Instance::create(instance_id, config).await,
    };
    let mut instance = match started {
        Ok(instance) => instance,
        Err(fault) => {
            warn!("Instance {instance_id} can't start: {fault:?}");
            handle.barrier_failed(format!("{fault:?}"));
            return;
        }
    };
    handle.barrier_reached(barrier, None);

    while let Some((command, stop)) = commands.recv().await {
        match command {
            InstanceCommand::Run {
                resume_at,
                checkpoint,
                ..
            } => {
                let stop = stop.expect("Run command carries a stop receiver");
                if let Err(fault) = instance.run(&handle, resume_at, checkpoint, stop).await {
                    warn!("Instance {instance_id} faulted while running: {fault:?}");
                    handle.request_checkpoint(true, Some(format!("{fault:?}")));
                }
            }
            InstanceCommand::PauseAndSave {
                checkpoint_root,
                barrier,
                ..
            } => {
                match instance
                    .checkpoint_and_pause(&checkpoint_root, &*file_store)
                    .await
                {
                    Ok(time) => handle.barrier_reached(barrier, Some(time)),
                    Err(fault) => {
                        warn!("Instance {instance_id} can't be saved: {fault:?}");
                        handle.barrier_failed(format!("{fault:?}"));
                        return;
                    }
                }
            }
            InstanceCommand::Start { .. } | InstanceCommand::Stop { .. } => {
                panic!("Instance {instance_id} task only receives Run and PauseAndSave")
            }
        }
    }
}
