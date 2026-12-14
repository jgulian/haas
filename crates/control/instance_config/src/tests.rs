use serde_json::{from_value, json};

use crate::VmRequest;

#[test]
fn a_client_cannot_choose_the_vm_image() {
    let qemu = json!({"cpus": 1, "memory_mib": 1024, "disk_gib": 1});
    let firecracker = json!({"cpus": 1, "memory_mib": 1024});

    for (backend, resources) in [("Qemu", qemu), ("Firecracker", firecracker)] {
        let request = json!({backend: {"resources": resources, "image": "/client/chosen"}});

        assert!(from_value::<VmRequest>(request).is_err());
    }
}
