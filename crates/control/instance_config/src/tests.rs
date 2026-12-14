use serde_json::{from_value, json};

use crate::VmRequest;

#[test]
fn a_client_cannot_choose_the_vm_image() {
    let resources = json!({"cpus": 1, "memory_mib": 1024, "disk_gib": 1});

    for backend in ["Qemu", "Firecracker"] {
        let request = json!({backend: {"resources": resources, "image": "/client/chosen"}});

        assert!(from_value::<VmRequest>(request).is_err());
    }
}

#[test]
fn a_firecracker_instance_requires_a_disk_size() {
    let vm = json!({"Firecracker": {"resources": {"cpus": 1, "memory_mib": 1024}}});

    assert_eq!(
        from_value::<VmRequest>(vm).unwrap_err().to_string(),
        "missing field `disk_gib`"
    );
}
