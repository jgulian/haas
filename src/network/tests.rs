use super::nameserver;

#[test]
fn the_first_nameserver_is_the_resolver() {
    let resolv_conf = "# generated\nsearch example.net\nnameserver 127.0.0.53\nnameserver 10.0.0.1\noptions edns0\n";

    assert_eq!(nameserver(resolv_conf), Some("127.0.0.53".parse().unwrap()));
}

#[test]
fn an_ipv6_nameserver_is_accepted() {
    assert_eq!(nameserver("nameserver ::1\n"), Some("::1".parse().unwrap()));
}

#[test]
fn a_file_without_a_valid_nameserver_names_none() {
    assert_eq!(nameserver("search example.net\nnameserver\n"), None);
    assert_eq!(nameserver("nameserver not-an-address\n"), None);
}
