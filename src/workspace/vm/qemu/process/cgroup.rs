//! The host cgroup one QEMU process runs in, which measures the whole VM from outside the
//! guest. It reads only cgroup v2 core files, so no controller has to be enabled, and imports
//! nothing from the rest of the crate. Start at [`Cgroup`].

#[cfg(test)]
mod tests;

use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use uuid::Uuid;

/// Where the cgroup v2 hierarchy is mounted.
const ROOT: &str = "/sys/fs/cgroup";

/// A cgroup of one QEMU process's own, made a child of the cgroup haas runs in. Owns the
/// directory, which [`Self::remove`] deletes once the process has exited; one left behind by
/// a crash is empty and harmless.
pub(super) struct Cgroup {
    path: PathBuf,
}

impl Cgroup {
    /// Creates the cgroup and moves process `pid` into it.
    ///
    /// # Errors
    /// - Haas doesn't run under cgroup v2, or can't write its own cgroup. In a container that
    ///   means it needs a writable cgroup, such as `docker run --privileged`, besides
    ///   `--device /dev/kvm`. A cgroup that was created is removed again.
    pub(super) fn create(pid: u32) -> Result<Self> {
        let own = fs::read_to_string("/proc/self/cgroup").context("Read haas's cgroup")?;
        let relative = own
            .trim_end()
            .strip_prefix("0::/")
            .context("Haas must run under cgroup v2")?;
        let path = Path::new(ROOT)
            .join(relative)
            .join(format!("haas-qemu-{}", Uuid::new_v4()));
        fs::create_dir(&path).with_context(|| {
            format!(
                "Create the VM's cgroup {}; haas needs a writable cgroup",
                path.display()
            )
        })?;
        let cgroup = Self { path };
        if let Err(error) = fs::write(cgroup.path.join("cgroup.procs"), pid.to_string()) {
            let error = anyhow::Error::from(error).context("Move QEMU into its cgroup");
            return Err(match cgroup.remove() {
                Ok(()) => error,
                Err(cleanup) => {
                    error.context(format!("Removing the cgroup also failed: {cleanup:#}"))
                }
            });
        }

        Ok(cgroup)
    }

    /// The CPU time of every process in the cgroup, from `cpu.stat`'s `usage_usec`.
    ///
    /// # Errors
    /// - `cpu.stat` can't be read or lacks `usage_usec`.
    pub(super) fn cpu(&self) -> Result<Duration> {
        let stat = fs::read_to_string(self.path.join("cpu.stat")).context("Read cpu.stat")?;
        let usage = stat
            .lines()
            .find_map(|line| line.strip_prefix("usage_usec "))
            .context("cpu.stat has no usage_usec")?;

        Ok(Duration::from_micros(usage.parse()?))
    }

    /// How long some of the cgroup's work waited for `resource` (`cpu`, `memory` or `io`):
    /// the `total` of the `some` line in its pressure file.
    ///
    /// # Errors
    /// - The pressure file can't be read or has no `some` total.
    pub(super) fn stall(&self, resource: &str) -> Result<Duration> {
        let file = format!("{resource}.pressure");
        let pressure =
            fs::read_to_string(self.path.join(&file)).with_context(|| format!("Read {file}"))?;
        let total = pressure
            .lines()
            .find(|line| line.starts_with("some "))
            .and_then(|line| {
                line.split(' ')
                    .find_map(|field| field.strip_prefix("total="))
            })
            .with_context(|| format!("{file} has no some total"))?;

        Ok(Duration::from_micros(total.parse()?))
    }

    /// Deletes the cgroup.
    ///
    /// # Assumptions
    /// - Every process that was in it has exited and been reaped.
    ///
    /// # Errors
    /// - The directory can't be removed.
    pub(super) fn remove(&self) -> Result<()> {
        fs::remove_dir(&self.path)
            .with_context(|| format!("Remove the VM's cgroup {}", self.path.display()))
    }
}
