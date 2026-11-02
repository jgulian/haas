#[cfg(test)]
mod tests;

mod api;
mod image;

use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
    process::Stdio,
    time::SystemTime,
};

use serde_json::json;
use tokio::process::{Child, Command};

use self::{
    api::{Api, VmState},
    image::Image,
};
use super::{
    Fault, HaasDomainFault,
    channel::{ChannelEnd, ChannelName, ChannelPositions, Channels, unix},
    shell::GuestShell,
    socket_pair,
};

const GUEST_CID: u32 = 3;

struct FirecrackerVm {
    child: Child,
    api: Api,
    channels: Channels,
    shell: GuestShell,
    directory: PathBuf,
    saves: u64,
}

struct FirecrackerSave {
    snapshot: PathBuf,
    memory: PathBuf,
}

impl FirecrackerVm {
    async fn boot(
        image: &Image,
        directory: &Path,
        channels: &[ChannelName],
    ) -> Result<FirecrackerVm, Fault> {
        let socket = directory.join("firecracker.socket");
        let config = directory.join("firecracker.json");
        let log = directory.join("firecracker.log");
        let vsock = directory.join("vsock.socket");
        let failed = |path: &Path| {
            let path = path.to_path_buf();
            move |error| Fault::Haas(HaasDomainFault::Files { path, error })
        };
        let connections = unix::listen(&directory.join(format!("vsock.socket_{GUEST_CID}")))
            .map_err(Fault::Haas)?;
        let channels = Channels::start(connections, channels, &ChannelPositions::default());
        let mut json = image.config();
        json["vsock"] = json!({ "guest_cid": GUEST_CID, "uds_path": vsock });
        let json = serde_json::to_vec(&json).expect("A config is JSON");
        tokio::fs::write(&config, json)
            .await
            .map_err(failed(&config))?;
        let stderr = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .map_err(failed(&log))?;
        let (console, firecrackers_console) = socket_pair();
        let firecrackers_input = firecrackers_console
            .try_clone()
            .expect("A socket's fd can be duplicated");
        let child = Command::new("firecracker")
            .arg("--api-sock")
            .arg(&socket)
            .arg("--config-file")
            .arg(&config)
            .arg("--log-path")
            .arg(&log)
            .stdin(Stdio::from(firecrackers_input))
            .stdout(Stdio::from(firecrackers_console))
            .stderr(stderr)
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| Fault::Haas(HaasDomainFault::Spawn(error)))?;
        let shell = GuestShell::start(console).await.map_err(Fault::Guest)?;

        Ok(FirecrackerVm {
            child,
            api: Api::new(&socket),
            channels,
            shell,
            directory: directory.to_path_buf(),
            saves: 0,
        })
    }

    async fn checkpoint(&mut self) -> Result<FirecrackerSave, Fault> {
        let number = self.saves;
        self.saves += 1;
        let save = FirecrackerSave {
            snapshot: self.directory.join(format!("snapshot-{number}")),
            memory: self.directory.join(format!("memory-{number}")),
        };

        self.api
            .set_state(VmState::Paused)
            .await
            .map_err(Fault::Haas)?;
        self.api
            .create_snapshot(&save.snapshot, &save.memory)
            .await
            .map_err(Fault::Haas)?;

        Ok(save)
    }

    async fn resume(&mut self, at: SystemTime) -> Result<(), Fault> {
        self.api
            .set_state(VmState::Resumed)
            .await
            .map_err(Fault::Haas)?;

        self.shell.set_clock(at).await.map_err(Fault::Guest)
    }

    async fn kill(mut self) {
        self.child.kill().await.expect("Firecracker can be killed");
    }

    fn channel(&self, name: ChannelName) -> ChannelEnd {
        self.channels.end(name)
    }
}
