//! The workspace service: hosting each workspace it holds a lease on, and answering the requests
//! sent to it.
//!
//! Diagrams, in `diagrams/`: the general model (`general_model.svg`), and a sequence diagram each
//! for leasing, a new workspace, a capability request, a guest failure, a workspace checkpoint, a
//! workspace restore and deleting files.

mod capabilities;
mod claim;
mod save;
