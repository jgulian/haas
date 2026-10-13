//! Which names a workspace's guest may connect to. [`NetworkPolicy::new`] builds one from a
//! caller's entries, and the relay asks [`NetworkPolicy::admits`] about each connection. It
//! imports nothing from the rest of the crate.
#[cfg(test)]
mod tests;

use std::{collections::BTreeSet, net::IpAddr};

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

/// Which names a workspace's guest may connect to, by the name its TCP connection carries: a
/// TLS server name or an HTTP `Host`. Names match exactly.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkPolicy {
    /// When present, only these names are admitted, and a connection without a name is refused.
    allow: Option<BTreeSet<String>>,
    /// Names refused even when `allow` lists them.
    deny: BTreeSet<String>,
}

impl NetworkPolicy {
    /// Each entry is a domain name, compared without case or a trailing dot.
    ///
    /// # Errors
    /// - An entry is not a domain name; IP addresses are not domain names.
    pub fn new(allow: Option<Vec<String>>, deny: Vec<String>) -> Result<Self> {
        Ok(Self {
            allow: allow.map(|entries| domains(&entries)).transpose()?,
            deny: domains(&deny)?,
        })
    }

    /// Whether the relay reads each connection's name before dialing. Under a policy that
    /// admits everything, a connection goes straight to the address the guest chose.
    pub(super) fn inspects(&self) -> bool {
        self.allow.is_some() || !self.deny.is_empty()
    }

    /// Whether a connection carrying `name`, or no name, may go through.
    pub(super) fn admits(&self, name: Option<&str>) -> bool {
        let Some(name) = name else {
            return self.allow.is_none();
        };
        let name = canonical(name);

        !self.deny.contains(&name)
            && self
                .allow
                .as_ref()
                .is_none_or(|allow| allow.contains(&name))
    }
}

/// `entries` as policies compare them.
///
/// # Errors
/// - An entry is not a domain name.
fn domains(entries: &[String]) -> Result<BTreeSet<String>> {
    let mut domains = BTreeSet::new();
    for entry in entries {
        let domain = canonical(entry);
        let is_label = |label: &str| {
            !label.is_empty()
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        };
        if domain.parse::<IpAddr>().is_ok() || !domain.split('.').all(is_label) {
            bail!("`{entry}` is not a domain name");
        }
        domains.insert(domain);
    }

    Ok(domains)
}

/// `name` as policies compare it: lowercase, without a trailing dot.
fn canonical(name: &str) -> String {
    name.strip_suffix('.').unwrap_or(name).to_ascii_lowercase()
}
