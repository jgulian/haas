//! Linux process tree ownership for a worker with delegated cgroup v2.

mod console;
#[cfg(test)]
mod tests;
mod vm;

pub use vm::{SandboxSave, SandboxSpecification, SandboxVm};

use std::fs::{self, File};
use std::io::{self, Read, Seek, Write};
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use rustix::event::{PollFd, PollFlags, poll};
use rustix::io::{retry_on_intr, write};
use rustix::process::{Pid, Signal, WaitOptions, kill_process, waitpid};

use console::{Console, Pipes};

/// Owns bubblewrap, its PID namespace and its dedicated cgroup. Dropping it
/// kills the whole tree, including frozen descendants in other sessions.
pub struct Sandbox {
    child: Child,
    restored: Option<Pid>,
    directory: PathBuf,
    events: File,
    freezer: File,
    kill: File,
}

/// A guest's TCP connections are saved with it, whether their peers are on its
/// loopback or beyond its card.
fn criu(action: &str, images: &Path) -> Command {
    let mut command = Command::new("criu");
    command
        .args([
            action,
            "--no-default-config",
            "--manage-cgroups=ignore",
            "--tcp-established",
            "--images-dir",
        ])
        .arg(images);
    command
}

impl Sandbox {
    /// The in-root reaper avoids mapping bubblewrap's executable outside the
    /// saved filesystem. UID 0 inside maps only to worker UID 1000.
    /// The guest may configure only its own network namespace, which its own
    /// user namespace owns.
    /// It has the name `/etc/hosts` has, so it looks itself up without a
    /// nameserver.
    fn boot(root: &Path, script: &str) -> io::Result<(Self, Console)> {
        // The launching Tokio thread can retire before the guest. Lifetime
        // belongs to the worker cgroup, not a parent-thread death signal.
        let mut command = Command::new("setpriv");
        command
            .args([
                "--reuid=1000",
                "--regid=1000",
                "--clear-groups",
                "--",
                "bwrap",
            ])
            .args([
                "--unshare-all",
                "--unshare-user",
                "--uid",
                "0",
                "--gid",
                "0",
            ])
            .args(["--cap-drop", "ALL", "--cap-add", "CAP_NET_ADMIN"])
            .args(["--hostname", "localhost"])
            .args(["--as-pid-1", "--new-session", "--clearenv", "--bind"])
            .arg(root)
            .args(["/", "--proc", "/proc"])
            .args(["--dev-bind", "/dev/null", "/dev/null"])
            .args(["--", "/bin/sh", "-c"])
            .args([r#"/bin/sh -c "$1"; wait"#, "init"])
            .arg(script);
        Console::start(command)
    }

    /// The guest's PID 1, as the worker sees it.
    fn init(&self) -> io::Result<String> {
        if let Some(pid) = self.restored {
            return Ok(pid.as_raw_nonzero().to_string());
        }
        let pid = self.child.id();
        let children = fs::read_to_string(format!("/proc/{pid}/task/{pid}/children"))?;
        Ok(children.trim().to_owned())
    }

    /// The guest's network namespace.
    fn network_namespace(&self) -> io::Result<OwnedFd> {
        Ok(File::open(format!("/proc/{}/ns/net", self.init()?))?.into())
    }

    /// With TCP repair CRIU 4.2 must release the sockets on dump. Request
    /// the freeze while the tasks are seized so guest code cannot run.
    fn dump_and_freeze(&mut self, images: &Path) -> io::Result<()> {
        let init = self.init()?;
        let hook = images.join("freeze");
        fs::write(
            &hook,
            r#"#!/bin/sh
if [ "$CRTOOLS_SCRIPT_ACTION" = post-dump ]; then
    echo 1 > "$FREEZER"
fi
"#,
        )?;
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o700))?;

        let status = criu("dump", images)
            .args([
                "--leave-running",
                "--network-lock",
                "skip",
                "--tree",
                &init,
                "--external",
                "mnt[/]:root",
                "--external",
                "mnt[/dev/null]:null",
            ])
            .arg("--action-script")
            .arg(hook)
            .env("FREEZER", self.directory.join("cgroup.freeze"))
            .status()?;
        if !status.success() {
            return Err(io::Error::other("CRIU dump failed"));
        }
        self.wait_for("frozen 1")
    }

    /// Restore as our child. Convert CRIU's stopped tasks to a frozen cgroup
    /// before clearing their stop signals so the same resume works for both.
    fn restore(root: &Path, images: &Path, pipes: &Pipes) -> io::Result<(Self, Console)> {
        let mut restore = criu("restore", images);
        restore
            .args([
                "--leave-stopped",
                "--restore-detached",
                "-o",
                "restore.log",
                "--restore-sibling",
                "--pidfile",
                "pid",
                "--root",
            ])
            .arg(root)
            .arg("--external")
            .arg(format!("mnt[root]:{}", root.display()))
            .args(["--external", "mnt[null]:/dev/null"]);
        for (fd, name) in pipes.0.iter().enumerate() {
            restore.arg("--inherit-fd").arg(format!("fd[{fd}]:{name}"));
        }
        let (mut sandbox, console) = Console::start(restore)?;
        if !sandbox.child.wait()?.success() {
            return Err(io::Error::other("CRIU restore failed"));
        }
        let pid = fs::read_to_string(images.join("pid"))?;
        sandbox.restored = Some(
            Pid::from_raw(pid.trim().parse().expect("CRIU writes a PID")).expect("PID is positive"),
        );
        sandbox.freeze()?;
        let members = fs::read_to_string(sandbox.directory.join("cgroup.procs"))?;
        for line in members.lines() {
            let pid = Pid::from_raw(line.parse().expect("cgroup.procs lists PIDs"))
                .expect("PID is positive");
            kill_process(pid, Signal::CONT)?;
        }
        Ok((sandbox, console))
    }

    fn thaw(&mut self) -> io::Result<()> {
        self.freezer.write_all(b"0")?;
        self.wait_for("frozen 0")
    }

    /// Starts bubblewrap with its PID 1 reaper, a read-only root and a socket
    /// for stdin and stdout. The caller waits for readiness on the socket.
    pub fn spawn(root: &Path, argv: &[&str], console: UnixStream) -> io::Result<Self> {
        let mut command = Command::new("bwrap");
        command
            .args([
                "--unshare-all",
                "--new-session",
                "--die-with-parent",
                "--clearenv",
            ])
            .arg("--ro-bind")
            .arg(root)
            .arg("/")
            .arg("--")
            .args(argv)
            .stdin(OwnedFd::from(console.try_clone()?))
            .stdout(OwnedFd::from(console))
            .stderr(Stdio::null());

        Self::start(command)
    }

    /// Runs the launcher and all its descendants in a fresh worker cgroup.
    fn start(command: Command) -> io::Result<Self> {
        let membership = fs::read_to_string("/proc/self/cgroup")?;
        let parent = membership
            .lines()
            .find_map(|line| line.strip_prefix("0::/"))
            .expect("The worker uses cgroup v2");
        let directory = Path::new("/sys/fs/cgroup")
            .join(parent)
            .join(format!("haas-sandbox-{:016x}", fastrand::u64(..)));
        fs::create_dir(&directory)?;

        let result = Self::launch(&directory, command);
        if result.is_err() {
            fs::remove_dir(directory).expect("An unused cgroup can be removed");
        }
        result
    }

    /// Opens all controls before starting a child. The child joins the cgroup
    /// before exec, so even the first fork inherits membership.
    fn launch(directory: &Path, mut command: Command) -> io::Result<Self> {
        let events = File::open(directory.join("cgroup.events"))?;
        let control = |name: &str| File::options().write(true).open(directory.join(name));
        let freezer = control("cgroup.freeze")?;
        let kill = control("cgroup.kill")?;
        let procs = control("cgroup.procs")?;

        // SAFETY: write is async-signal-safe. Writing zero moves only the
        // calling process, and the descriptor closes on exec.
        unsafe {
            command.pre_exec(move || {
                write(&procs, b"0")?;
                Ok(())
            });
        }

        Ok(Self {
            child: command.spawn()?,
            restored: None,
            directory: directory.to_owned(),
            events,
            freezer,
            kill,
        })
    }

    /// Blocks until the kernel reports that the entire cgroup is frozen.
    pub fn freeze(&mut self) -> io::Result<()> {
        self.freezer.write_all(b"1")?;
        self.wait_for("frozen 1")
    }

    /// Reads and waits on the same open file, so a change between reading
    /// the state and entering poll is still reported.
    fn wait_for(&mut self, state: &str) -> io::Result<()> {
        let mut events = String::new();
        loop {
            self.events.rewind()?;
            events.clear();
            self.events.read_to_string(&mut events)?;
            if events.lines().any(|line| line == state) {
                return Ok(());
            }

            let mut fds = [PollFd::new(&self.events, PollFlags::PRI)];
            retry_on_intr(|| poll(&mut fds, None))?;
        }
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        self.kill
            .write_all(b"1")
            .expect("The worker owns the cgroup");
        self.wait_for("populated 0")
            .expect("All sandbox processes exit");
        self.child.wait().expect("The worker reaps bubblewrap");
        if let Some(pid) = self.restored {
            waitpid(Some(pid), WaitOptions::empty()).expect("The worker reaps restored PID 1");
        }
        fs::remove_dir(&self.directory).expect("The empty cgroup can be removed");
    }
}
