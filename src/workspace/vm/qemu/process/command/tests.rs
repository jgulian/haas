use super::*;

#[test]
fn qmp_option_doubles_commas_and_wraps_the_path() {
    let option = qmp_option(Path::new("/tmp/a,b/qmp.sock")).unwrap();
    assert_eq!(option, "unix:/tmp/a,,b/qmp.sock,server=on,wait=off");
}
