use serde_json::{Value, json};

use super::*;

fn save(token: i64, generation: u64, os: &[&str], workspace: &[&str]) -> Save {
    let vm = json!({
        "purpose": "checkpoint",
        "disks": { "os": os, "workspace": workspace },
        "ram": [],
        "image": ["image/seed.img"],
        "config": {
            "memory_mib": 512,
            "cpus": 1,
            "accelerator": "tcg",
            "machine": "q35",
            "cpu": "qemu64",
            "capabilities": {
                "network": { "allow": null, "deny": [] },
                "hibernation": {},
                "codex_exec_server": {},
            },
        },
        "qemu_version": {},
        "platform": "alpine",
        "memory": format!("{}/memory.bin", Save::directory(token, generation)),
        "capabilities": {
            "network": {},
            "hibernation": { "frozen": false },
            "codex_exec_server": {},
        },
    });

    Save {
        directory: Save::directory(token, generation),
        vm: serde_json::from_value(vm).unwrap(),
        sessions: Runner::default(),
        usage: Usage::default(),
        through: SequenceIndex(0),
    }
}

fn keys(keys: &[&str]) -> Vec<ObjectKey> {
    keys.iter()
        .map(|key| ObjectKey::new(*key).unwrap())
        .collect()
}

#[test]
fn a_save_names_its_objects_by_token_and_generation() {
    let first = save(3, 1, &["os-3-1.qcow2"], &["workspace-3-1.raw"]);

    assert_eq!(first.directory, "saves/3-1");
    assert_eq!(first.manifest(), "saves/3-1/manifest.json");
    assert_eq!(
        first.vm.files().collect::<Vec<_>>(),
        [
            "disks/os-3-1.qcow2",
            "disks/workspace-3-1.raw",
            "image/seed.img",
            "saves/3-1/memory.bin",
        ]
    );
}

#[test]
fn a_save_uploads_only_what_the_previous_one_lacks_and_replaces_the_rest() {
    let first = save(3, 1, &["os-3-1.qcow2"], &["workspace-3-1.raw"]);
    let second = save(
        5,
        1,
        &["os-3-1.qcow2", "os-5-2.qcow2"],
        &["workspace-3-1.raw", "workspace-5-2.qcow2"],
    );

    assert_eq!(first.uploads(None).len(), 4);
    assert_eq!(
        second.uploads(Some(&first)),
        [
            "disks/os-5-2.qcow2",
            "disks/workspace-5-2.qcow2",
            "saves/5-1/memory.bin",
        ]
    );
    assert_eq!(
        second.replaces(&first),
        ["saves/3-1/manifest.json", "saves/3-1/memory.bin"]
    );

    // A hibernation flattens both chains, so the overlays go too.
    let hibernated = save(5, 2, &["os-5-3.qcow2"], &["workspace-5-3.raw"]);
    assert_eq!(
        hibernated.replaces(&second),
        [
            "disks/os-3-1.qcow2",
            "disks/os-5-2.qcow2",
            "disks/workspace-3-1.raw",
            "disks/workspace-5-2.qcow2",
            "saves/5-1/manifest.json",
            "saves/5-1/memory.bin",
        ]
    );
}

#[test]
fn only_objects_of_the_workspace_outside_the_latest_save_are_unreferenced() {
    let latest = save(5, 2, &["os-5-3.qcow2"], &["workspace-5-3.raw"]);
    let listed = keys(&[
        "workspaces/1/disks/os-4-2.qcow2",
        "workspaces/1/disks/os-5-3.qcow2",
        "workspaces/1/disks/workspace-5-3.raw",
        "workspaces/1/image/seed.img",
        "workspaces/1/saves/4-1/memory.bin",
        "workspaces/1/saves/5-2/manifest.json",
        "workspaces/1/saves/5-2/memory.bin",
        "workspaces/10/saves/1-1/manifest.json",
    ]);

    let unreferenced = |latest| {
        Save::unreferenced(latest, "workspaces/1", &listed)
            .into_iter()
            .map(ObjectKey::as_str)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        unreferenced(Some(&latest)),
        [
            "workspaces/1/disks/os-4-2.qcow2",
            "workspaces/1/saves/4-1/memory.bin",
        ]
    );
    assert_eq!(unreferenced(None).len(), 7);
}

#[test]
fn a_save_manifest_carries_the_runner_sessions() {
    let first = save(3, 1, &["os-3-1.qcow2"], &["workspace-3-1.raw"]);
    let mut stored: Value = serde_json::to_value(&first).unwrap();
    stored["usage"] = json!({
        "cpu_ms": 1500,
        "cpu_stall_ms": 20,
        "memory_stall_ms": 0,
        "io_stall_ms": 7,
        "memory_peak_bytes": 268_435_456,
    });
    stored["sessions"] = json!({
        "sessions": { "7": {
            "thread": 2,
            "offset": 120,
            "started": { "secs": 30, "nanos": 0 },
            "ended": null,
        } },
        "threads": { "2": {
            "settled": { "secs": 4, "nanos": 500_000_000 },
            "finished": [[{ "secs": 31, "nanos": 0 }, { "secs": 33, "nanos": 0 }]],
            "reported_ms": 4000,
        } },
    });

    let restored: Save = serde_json::from_value(stored.clone()).unwrap();
    assert_eq!(restored.directory, "saves/3-1");
    assert_eq!(serde_json::to_value(&restored).unwrap(), stored);
}
