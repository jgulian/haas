use super::*;

#[test]
fn accepts_paths_within_the_sun_path_limit() {
    let path = Path::new("/tmp/haas-qmp-abcdef/qmp.sock");
    assert!(ensure_socket_path_fits(path).is_ok());
}

#[test]
fn rejects_paths_at_or_over_the_sun_path_limit() {
    let long_dir = "a".repeat(SUN_PATH_LIMIT);
    let path = PathBuf::from("/tmp").join(long_dir).join("qmp.sock");

    let error = ensure_socket_path_fits(&path).unwrap_err();
    assert!(error.to_string().contains("socket path too long"));
}
