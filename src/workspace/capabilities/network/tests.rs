use super::{Network, NetworkPolicy, nameserver};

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

#[test]
fn routes_on_port_0_or_the_dns_port_are_refused() {
    for route in ["10.0.0.5:0", "10.0.0.5:53"] {
        assert!(Network::new(NetworkPolicy::default(), vec![route.parse().unwrap()]).is_err());
    }
    assert!(
        Network::new(
            NetworkPolicy::default(),
            vec!["[fd00::5]:22".parse().unwrap()]
        )
        .is_ok()
    );
}

#[test]
fn a_network_without_routes_is_stored_as_its_policy_alone() {
    let stored = serde_json::to_value(Network::default()).unwrap();

    assert_eq!(stored, serde_json::json!({ "allow": null, "deny": [] }));
    assert_eq!(
        serde_json::from_value::<Network>(stored).unwrap(),
        Network::default()
    );
}

#[test]
fn a_network_with_routes_round_trips() {
    let network = Network::new(
        NetworkPolicy::default(),
        vec!["10.0.0.5:22".parse().unwrap()],
    )
    .unwrap();
    let stored = serde_json::to_value(&network).unwrap();

    assert_eq!(stored["routes"], serde_json::json!(["10.0.0.5:22"]));
    assert_eq!(serde_json::from_value::<Network>(stored).unwrap(), network);
}
