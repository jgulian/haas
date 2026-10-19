use serde_json::json;

use super::*;

#[test]
fn a_manifest_keeps_what_its_capabilities_kept() {
    let stored = json!({
        "purpose": "hibernate",
        "disks": { "os": ["os-1-1.qcow2"], "workspace": ["workspace-1-2.raw"] },
        "ram": ["ram-1-1.layer"],
        "image": ["image/seed.img"],
        "memory": "saves/1/memory",
        "config": {
            "cpus": 1,
            "memory_mib": 4096,
            "accelerator": "kvm",
            "machine": "q35",
            "cpu": "host",
            "capabilities": {
                "network": { "allow": null, "deny": [] },
                "hibernation": {},
                "codex_exec_server": {},
            },
        },
        "qemu_version": { "qemu": { "major": 9, "minor": 2, "micro": 0 } },
        "platform": "x86_64",
        "capabilities": {
            "network": {},
            "hibernation": { "frozen": true },
            "codex_exec_server": {},
        },
    });

    let manifest: Manifest = serde_json::from_value(stored.clone()).unwrap();

    assert_eq!(serde_json::to_value(&manifest).unwrap(), stored);
}
