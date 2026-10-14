use super::NetworkPolicy;

fn entries(entries: &[&str]) -> Vec<String> {
    entries.iter().map(|entry| entry.to_string()).collect()
}

#[test]
fn the_default_policy_admits_everything_without_inspecting() {
    let policy = NetworkPolicy::default();

    assert!(!policy.inspects());
    assert!(policy.admits(None));
    assert!(policy.admits(Some("example.com")));
}

#[test]
fn an_allowlist_admits_only_its_names() {
    let policy = NetworkPolicy::new(Some(entries(&["Example.com."])), vec![]).unwrap();

    assert!(policy.inspects());
    assert!(policy.admits(Some("example.com")));
    assert!(policy.admits(Some("EXAMPLE.COM.")));
    assert!(!policy.admits(Some("www.example.com")));
    assert!(!policy.admits(None));
}

#[test]
fn an_empty_allowlist_admits_nothing() {
    let policy = NetworkPolicy::new(Some(vec![]), vec![]).unwrap();

    assert!(!policy.admits(Some("example.com")));
    assert!(!policy.admits(None));
}

#[test]
fn a_blocklist_refuses_its_names_and_admits_connections_without_one() {
    let policy = NetworkPolicy::new(None, entries(&["example.com"])).unwrap();

    assert!(policy.inspects());
    assert!(!policy.admits(Some("example.com")));
    assert!(policy.admits(Some("example.org")));
    assert!(policy.admits(None));
}

#[test]
fn deny_wins_over_allow() {
    let policy = NetworkPolicy::new(
        Some(entries(&["pypi.org", "files.pythonhosted.org"])),
        entries(&["pypi.org"]),
    )
    .unwrap();

    assert!(!policy.admits(Some("pypi.org")));
    assert!(policy.admits(Some("files.pythonhosted.org")));
}

#[test]
fn entries_that_are_not_domain_names_are_refused() {
    for entry in [
        "10.0.0.5",
        "::1",
        "",
        "example..com",
        "example.com:443",
        "*.example.com",
    ] {
        assert!(
            NetworkPolicy::new(Some(entries(&[entry])), vec![]).is_err(),
            "{entry:?} was accepted"
        );
        assert!(
            NetworkPolicy::new(None, entries(&[entry])).is_err(),
            "{entry:?} was accepted"
        );
    }
}
