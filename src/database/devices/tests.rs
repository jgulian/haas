use super::*;

#[test]
fn device_config_is_stored_with_its_resources_beside_its_capabilities() {
    let stored = serde_json::to_value(DeviceConfig::default()).unwrap();

    assert_eq!(
        stored,
        serde_json::json!({
            "resources": { "cpus": 1, "memory_mib": 4096 },
            "gpu": null,
            "capabilities": {
                "network": { "allow": null, "deny": [] },
                "hibernation": {},
                "codex_exec_server": {},
            },
        })
    );
    assert_eq!(
        serde_json::from_value::<DeviceConfig>(stored).unwrap(),
        DeviceConfig::default()
    );
}
