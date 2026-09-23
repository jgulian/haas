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
    assert!(error.to_string().contains("QMP socket path too long"));
}

#[test]
fn qmp_socket_placement_is_independent_of_the_runtime_directory_length() {
    let deep_runtime = PathBuf::from("/tmp").join("a".repeat(200)).join("runtime");
    let qmp_dir = tempfile::Builder::new()
        .prefix("haas-qmp-")
        .tempdir()
        .unwrap();
    let socket = qmp_dir.path().join("qmp.sock");

    assert!(deep_runtime.as_os_str().len() > SUN_PATH_LIMIT);
    assert!(ensure_socket_path_fits(&socket).is_ok());
}

#[test]
fn qmp_option_doubles_commas_and_wraps_the_path() {
    let option = qmp_option(Path::new("/tmp/a,b/qmp.sock")).unwrap();
    assert_eq!(option, "unix:/tmp/a,,b/qmp.sock,server=on,wait=off");
}
