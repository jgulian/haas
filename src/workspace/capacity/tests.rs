use std::num::{NonZeroU16, NonZeroU32};

use super::*;
use crate::{
    database::{Consistency, WorkspaceId},
    workspace::vm::{DeviceConfig, Gpu},
};

fn workspace(state: WorkspaceState, cpus: u16, memory_mib: u32) -> WorkspaceRecord {
    WorkspaceRecord {
        id: WorkspaceId(1),
        state,
        artifact_pointer: None,
        setup: None,
        device_config: DeviceConfig {
            resources: Resources {
                cpus: NonZeroU16::new(cpus).unwrap(),
                memory_mib: NonZeroU32::new(memory_mib).unwrap(),
            },
            gpu: None,
            capabilities: Default::default(),
        },
        image: None,
        checkpoint_pointer: None,
        consistency: Consistency::default(),
    }
}

#[test]
fn a_workspace_is_admitted_only_while_its_size_is_free() {
    let mut capacity = Capacity::new(4, 8192);
    let large = workspace(WorkspaceState::Requested, 3, 4096);
    let small = workspace(WorkspaceState::Ready, 1, 4096);

    assert!(!capacity.admits(&workspace(WorkspaceState::Requested, 5, 1)));
    assert!(!capacity.admits(&workspace(WorkspaceState::Requested, 1, 8193)));
    assert!(capacity.admits(&large));
    let reserved = capacity.reserve(&large).unwrap();
    assert!(!capacity.admits(&large));
    assert!(capacity.admits(&small));
    capacity.reserve(&small);
    assert_eq!(capacity, Capacity::new(0, 0));

    capacity.release(reserved);
    assert_eq!(capacity, Capacity::new(3, 4096));
}

#[test]
fn a_dead_workspace_takes_nothing_since_its_vm_never_starts() {
    let mut capacity = Capacity::new(0, 0);
    let dead = workspace(WorkspaceState::Dead, 64, 65536);

    assert!(capacity.admits(&dead));
    assert_eq!(capacity.reserve(&dead), None);
    assert_eq!(capacity, Capacity::new(0, 0));
}

#[test]
fn a_workspace_with_a_gpu_is_never_admitted_but_is_cleaned_up_once_dead() {
    let capacity = Capacity::new(64, 65536);
    let mut gpu = workspace(WorkspaceState::Requested, 1, 4096);
    gpu.device_config.gpu = Some(Gpu {
        kind: "nvidia-l4".into(),
        count: NonZeroU16::MIN,
    });

    assert!(!capacity.admits(&gpu));
    gpu.state = WorkspaceState::Dead;
    assert!(capacity.admits(&gpu));
}

#[test]
#[should_panic(expected = "A claimed workspace's CPUs fit what was free")]
fn reserving_more_than_is_free_breaks_the_claim_invariant() {
    Capacity::new(1, 4096).reserve(&workspace(WorkspaceState::Requested, 2, 1));
}
