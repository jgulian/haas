//! Moving the VM's device state into and out of a file, by file: migration and its events.

use std::path::Path;

use super::super::qmp::{
    Capability, Migrate, MigrateIncoming, MigrateSetCapabilities, Qmp, QmpCommand, QmpEvents,
};
use crate::domain::{Fault, HaasDomainFault};

/// Writes the stopped guest's device state to `path`. The guest's RAM is shared, so migration
/// leaves it out, and a save keeps it itself.
pub(crate) async fn save_devices(qmp: &Qmp, path: &Path) -> Result<(), Fault> {
    let mut events = start(qmp).await?;
    qmp.execute(Migrate { uri: uri(path) }).await?;

    finished(&mut events, Migrate::NAME).await
}

/// Reads the device state at `path` into a QEMU started to wait for it, which stays paused.
pub(crate) async fn load_devices(qmp: &Qmp, path: &Path) -> Result<(), Fault> {
    let mut events = start(qmp).await?;
    qmp.execute(MigrateIncoming { uri: uri(path) }).await?;

    finished(&mut events, MigrateIncoming::NAME).await
}

/// Leaves the shared RAM out of migrations, and turns on their events, which it returns.
async fn start(qmp: &Qmp) -> Result<QmpEvents, Fault> {
    let capabilities = MigrateSetCapabilities {
        capabilities: [
            Capability {
                capability: "x-ignore-shared",
                state: true,
            },
            Capability {
                capability: "events",
                state: true,
            },
        ],
    };
    qmp.execute(capabilities).await?;

    Ok(qmp.subscribe())
}

/// A migration's URI for the file at `path`.
fn uri(path: &Path) -> String {
    let path = path.to_str().expect("VM paths are UTF-8");
    assert!(!path.contains(','), "A file migration's path has no comma");

    format!("file:{path}")
}

/// Waits for the migration `command` started to finish.
async fn finished(events: &mut QmpEvents, command: &str) -> Result<(), Fault> {
    let ended = events
        .until(|event| {
            event.event == "MIGRATION"
                && matches!(
                    event.data["status"].as_str(),
                    Some("completed" | "failed" | "cancelled")
                )
        })
        .await?;
    if ended.data["status"] != "completed" {
        return Err(Fault::Haas(HaasDomainFault::Qemu {
            command: command.into(),
            error: ended.data.to_string(),
        }));
    }

    Ok(())
}
