//! What OpenHaaS commits to: the guarantees it keeps and the KPIs it is measured by. A page of
//! docs only.
//!
//! # Guarantees
//!
//! - Infrastructure failures, whether of a workspace, of HaaS itself or of a model, never appear
//!   in a thread's log.
//!   - Each one ends in either a new checkpoint or, for certain failures such as a failed model
//!     request or a failure of HaaS itself, a rollback to the latest checkpoint.
//!   - When the workspace itself is disconnected, because its VM crashed or its network went
//!     down, HaaS restarts the VM and tells the agent. It doesn't roll the workspace back, which
//!     could loop through the same failure and restart forever.
//! - Timing never changes what HaaS does. Nothing in HaaS decides by how long something took,
//!   so while HaaS is running, delaying any event by any number of milliseconds makes no
//!   noticeable change in its behavior.
//! - A client operation with an idempotency key takes effect once, however often it's retried.
//!   Creating a workspace or a thread with a key an earlier call used returns that call's
//!   ([`Database::create_workspace`], [`Database::create_thread`]), and the SDK finds a message
//!   or interrupt it already sent with a key in the log instead of sending it again.
//! - A workspace's [`Consistency`], chosen when it's created, decides which results, once
//!   delivered to a harness, are never rolled back. Every thread on the workspace, subagents
//!   included, follows it.
//!   - With none set, a rollback undoes every result since the latest checkpoint.
//!   - [`model`](Consistency::model): a model request waits until every earlier workspace result
//!     in its thread is durable, so a delivered model result is never rolled back.
//!   - [`external_tool`](Consistency::external_tool): the same for client tool requests.
//!   - [`workspace`](Consistency::workspace): a workspace result is delivered only once a
//!     checkpoint contains it, so nothing is ever rolled back.
//!   - Whatever the consistency, a subagent request waits, so it's never rolled back.
//!
//! ## Non-guarantees
//!
//! - Fairness. HaaS makes no attempt at fairness: when too few resources are provisioned, it
//!   serves work best effort.
//!
//! # KPIs
//!
//! # TODO
//!
//! - Go through HaaS for gaps in these guarantees, then document or fix each one.
//! - Formalize which infrastructure failures end in a rollback rather than a new checkpoint.

use crate::database::{Consistency, Database};
