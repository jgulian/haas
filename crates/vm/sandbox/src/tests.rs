mod checkpoint;

use std::fs;
use std::io::Read;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use super::Sandbox;

#[test]
#[cfg_attr(
    not(feature = "sandbox"),
    ignore = "needs bubblewrap and delegated cgroup v2"
)]
fn a_child_in_a_new_session_freezes_and_dies_with_the_sandbox() {
    let (mut host, guest) = UnixStream::pair().unwrap();
    host.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let command = r#"echo $$; /bin/setsid /bin/sh -c 'echo ready; read line'; wait"#;
    let mut sandbox =
        Sandbox::spawn(Path::new("/usr"), &["/bin/sh", "-c", command], guest).unwrap();
    let mut ready = [0; 8];
    host.read_exact(&mut ready).unwrap();
    assert_eq!(&ready, b"2\nready\n");

    sandbox.freeze().unwrap();
    let group = sandbox.directory.clone();
    let events = fs::read_to_string(group.join("cgroup.events")).unwrap();
    assert!(events.lines().any(|line| line == "frozen 1"));
    assert!(events.lines().any(|line| line == "populated 1"));

    drop(sandbox);
    assert_eq!(host.read(&mut ready).unwrap(), 0);
    assert!(!group.exists());
}
