use std::process::Command;

use super::Cgroup;

#[test]
fn a_cgroup_measures_the_process_moved_into_it_and_is_removed_after_it_exits() {
    let mut child = Command::new("sh")
        .args(["-c", "i=0; while [ $i -lt 200000 ]; do i=$((i+1)); done"])
        .spawn()
        .unwrap();
    let cgroup = Cgroup::create(child.id()).unwrap();
    assert!(child.wait().unwrap().success());

    assert!(!cgroup.cpu().unwrap().is_zero(), "the busy loop used CPU");
    for resource in ["cpu", "memory", "io"] {
        cgroup.stall(resource).unwrap();
    }
    let path = cgroup.path.clone();
    cgroup.remove().unwrap();
    assert!(!path.exists());
}
