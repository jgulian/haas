use sqlx::PgPool;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::database::{self, SendMessageListener};
use machine::{CapabilityAddress, Control, MessageTarget};

/// The task that reads a session's user messages from the database for the
/// capability that runs its agent. It passes each on to that capability as a
/// capability message, a [`crate::SendMessageRequest`], and does nothing else.
///
/// The capability takes the message in a hook, which a save never sees halfway
/// through. The task can't change the capability's state itself, since it runs
/// during saves too.
///
/// It passes on one message at a time: the first after the one it was told to
/// read after ([`UserMessageReader::read_after`]). A message the capability
/// didn't take is passed on again. The task stops when this is dropped.
pub struct UserMessageReader {
    /// The request to read the next one after, or `None` to read none.
    reading_after: watch::Sender<Option<i64>>,
    task: JoinHandle<()>,
}

impl UserMessageReader {
    /// Starts reading the messages of the session `control`'s machine is an
    /// instance of, after request `after`, for `capability`.
    pub fn start(
        pool: PgPool,
        control: Control,
        capability: CapabilityAddress,
        after: Option<i64>,
    ) -> UserMessageReader {
        let (reading_after, reader_waits_on) = watch::channel(after);
        let task = tokio::spawn(read_user_messages(
            pool,
            control,
            capability,
            reader_waits_on,
        ));

        UserMessageReader {
            reading_after,
            task,
        }
    }

    /// Reads the next message after request `after`, or none while it's `None`.
    pub fn read_after(&self, after: Option<i64>) {
        self.reading_after.send_if_modified(|reading_after| {
            let changed = *reading_after != after;
            *reading_after = after;

            changed
        });
    }
}

impl Drop for UserMessageReader {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// What the [`UserMessageReader`]'s task does.
async fn read_user_messages(
    pool: PgPool,
    control: Control,
    capability: CapabilityAddress,
    mut reading_after: watch::Receiver<Option<i64>>,
) {
    database::create_tables(&pool).await;
    let mut requests = SendMessageListener::new(&pool, control.instance().session).await;

    loop {
        let after = reading_after
            .wait_for(Option::is_some)
            .await
            .expect("The reader outlives its task")
            .expect("The task waited for a request to read after");
        let request = requests.next_after(after).await;
        let message = rmpv::ext::to_value(request).expect("A request serializes to msgpack");
        control.send_message(MessageTarget::Capability(capability.clone()), message);
        reading_after
            .changed()
            .await
            .expect("The reader outlives its task");
    }
}
