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
//!   - A thread whose harness calls a [proprietary](crate::database::HarnessEndpoint::Proprietary)
//!     endpoint can't have its model calls held back, so a workspace with `model` but not
//!     `workspace` consistency refuses it.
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
//!
//! # Glossary
//!
//! - **Workspace:** a package of execution state apart from any machine, which harness requests
//!   act on.
//! - **Guest:** the VM a workspace runs in, and everything running inside it.
//! - **Harness:** the agent program, such as Codex or OpenCode, whose requests a workspace answers.
//! - **Checkpoint:** a durable save of a workspace that holds every answer up to a request. A
//!   workspace never goes back before its latest checkpoint.
//! - **Harness log:** everything one thread's harness did and got back, in order: its requests
//!   to the model, the workspace and the client, each request's answer, and the harness's own
//!   records. A tree is rebuilt from its threads' harness logs. Stored as `thread_log`.
//! - **Workspace log:** the order in which a workspace takes requests, across every thread that
//!   uses it. Each entry points at a workspace request in some thread's harness log, and holds no
//!   answer itself. A checkpoint covers a prefix of it. Stored as `workspace_events`.
//! - **Infrastructure failure:** a failure of HaaS itself, a workspace's machine or a model,
//!   rather than of anything the harness or guest did.
//!
//! # Diagrams
//!
//! Every diagram these docs link to, by the module that owns it, as `scripts/diagrams.py` lists
//! them.
#![cfg_attr(
    all(doc, not(doctest)),
    doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/target/diagrams/index.md"))
)]

use crate::database::{Consistency, Database};
