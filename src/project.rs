//! What OpenHaaS commits to: the guarantees it keeps and the KPIs it is measured by. A page of
//! docs only, holding no code.
//!
//! # Guarantees
//!
//! - Infrastructure failures, whether of a workspace, of HaaS itself or of a model, never appear
//!   in a thread's log.
//!   - Each one ends in either a new checkpoint or a rollback to the latest checkpoint.
//!   - When the workspace itself is disconnected, because its VM crashed or its network went
//!     down, HaaS restarts the VM and tells the agent.
//! - Timing never changes what HaaS does. Nothing in HaaS decides by how long something took,
//!   so while HaaS is running, delaying any event by any number of milliseconds makes no
//!   noticeable change in its behavior.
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
//! Go through HaaS for gaps in these guarantees, then document or fix each one.
