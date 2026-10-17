use super::*;

#[test]
fn keys_reject_empty_hidden_and_parent_segments() {
    for bad in [
        "",
        "/a",
        "a/",
        "a//b",
        "a/./b",
        "a/../b",
        ".partial-x",
        "a/.b",
        "a\0b",
    ] {
        assert!(ObjectKey::new(bad).is_err(), "{bad:?}");
    }
    assert_eq!(
        ObjectKey::new("workspaces/7/disks/os-3.qcow2")
            .unwrap()
            .as_str(),
        "workspaces/7/disks/os-3.qcow2"
    );
}
