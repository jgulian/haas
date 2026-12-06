//! Runs commands in a guest over the `guest_tools` channel.

#[cfg(test)]
mod tests;

mod config;
mod guest_tools;
mod messages;
mod state;

pub use self::{
    config::GuestToolsConfig,
    guest_tools::GuestTools,
    messages::{Io, Refused},
};
