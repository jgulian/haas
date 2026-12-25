//! What the host knows of `haas-guest-tools`, the program that starts haas's
//! long-lived programs in a guest.

/// Where the images put `haas-guest-tools`. The guest's console doesn't have
/// it on its `PATH`.
pub const PATH: &str = "/usr/local/bin/haas-guest-tools";
