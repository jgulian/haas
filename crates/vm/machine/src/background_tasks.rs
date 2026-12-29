use std::future::Future;

use tokio::task::{AbortHandle, JoinSet};

/// The background tasks a machine's capabilities started
/// ([`crate::Control::spawn`]).
#[derive(Default)]
pub(crate) struct BackgroundTasks {
    tasks: JoinSet<()>,
    cancelled: bool,
}

impl BackgroundTasks {
    /// Starts `task`, which is cancelled at once after [`Self::cancel`].
    pub(crate) fn spawn(&mut self, task: impl Future<Output = ()> + Send + 'static) -> AbortHandle {
        while let Some(ended) = self.tasks.try_join_next() {
            assert!(
                !ended.is_err_and(|error| error.is_panic()),
                "A background task doesn't panic"
            );
        }

        let handle = self.tasks.spawn(task);
        if self.cancelled {
            handle.abort();
        }

        handle
    }

    /// Cancels every task, without waiting for them to end.
    pub(crate) fn cancel(&mut self) {
        self.cancelled = true;
        self.tasks.abort_all();
    }
}
