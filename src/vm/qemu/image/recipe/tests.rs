use serde_json::{Value, json};

use super::*;

fn layered(packages: &[&str], script: Option<&str>) -> Recipe {
    Recipe {
        base: Base::Alpine324,
        packages: packages.iter().map(|name| name.to_string()).collect(),
        script: script.map(str::to_owned),
    }
}

fn cloud_config(user_data: &str) -> Value {
    let body = user_data
        .strip_prefix("#cloud-config\n")
        .expect("user data starts with its header");

    serde_json::from_str(body).unwrap()
}

#[test]
fn the_id_is_stable_and_changes_with_every_input() {
    let alpine = Recipe::from(Base::Alpine324);
    assert_eq!(alpine.id(), Recipe::from(Base::Alpine324).id());
    assert_eq!(alpine.id().len(), 64);
    assert!(alpine.id().chars().all(|c| c.is_ascii_hexdigit()));

    let ids = [
        alpine.id(),
        Recipe::from(Base::Ubuntu2604).id(),
        layered(&["jq"], None).id(),
        layered(&["ripgrep"], None).id(),
        layered(&["jq", "ripgrep"], None).id(),
        layered(&["ripgrep", "jq"], None).id(),
        layered(&[], Some("touch /etc/a")).id(),
        layered(&["jq"], Some("touch /etc/a")).id(),
    ];
    for (i, id) in ids.iter().enumerate() {
        for other in &ids[i + 1..] {
            assert_ne!(id, other);
        }
    }
}

#[test]
fn an_image_that_adds_nothing_is_its_base() {
    assert_eq!(layered(&[], None), Recipe::from(Base::Alpine324));
    assert_eq!(layered(&[], None).parent(), None);
    assert_eq!(
        layered(&["jq"], None).parent(),
        Some(Recipe::from(Base::Alpine324))
    );
}

#[test]
fn a_base_bakes_the_guest_contract_and_a_user_image_bakes_only_its_own_layer() {
    let base = Recipe::from(Base::Ubuntu2604).bake();
    assert!(base.starts_with("set -eu\n"), "{base}");
    assert!(base.contains("install() {"), "{base}");
    assert!(
        base.ends_with("base bash git python3 qemu-guest-agent\n"),
        "{base}"
    );

    let user = layered(&["jq", "it's"], Some("echo 'hi' > /etc/motd")).bake();
    assert!(!user.contains("\nbase "), "{user}");
    assert!(
        user.ends_with("install 'jq' 'it'\\''s'\nsh -c 'echo '\\''hi'\\'' > /etc/motd'\n"),
        "{user}"
    );
}

#[test]
fn user_data_creates_the_guest_user_with_the_key_and_the_distros_root_rule() {
    let alpine = cloud_config(&Recipe::from(Base::Alpine324).user_data("ssh-ed25519 KEY"));
    assert_eq!(alpine["users"][0]["name"], GUEST_USER);
    assert_eq!(alpine["users"][0]["uid"], GUEST_UID);
    assert_eq!(
        alpine["users"][0]["ssh_authorized_keys"],
        json!(["ssh-ed25519 KEY"])
    );
    assert_eq!(alpine["mounts"][0][1], GUEST_WORKSPACE);
    assert_eq!(alpine["write_files"][0]["path"], "/etc/doas.d/haas.conf");

    let ubuntu = cloud_config(&Recipe::from(Base::Ubuntu2604).user_data("ssh-ed25519 KEY"));
    assert_eq!(
        ubuntu["write_files"],
        json!([{
            "path": "/etc/sudoers.d/haas",
            "permissions": "0440",
            "content": "haas ALL=(ALL) NOPASSWD:ALL\n",
        }])
    );
    assert_eq!(Recipe::from(Base::Ubuntu2604).root(), "sudo");
    assert_eq!(Recipe::from(Base::Alpine324).root(), "doas");
}

#[test]
fn the_network_config_matches_the_pinned_nics_and_carries_the_relays_addresses() {
    let config: Value = serde_json::from_str(&network_config()).unwrap();
    let ethernets = &config["ethernets"];
    assert_eq!(ethernets["eth0"]["match"]["macaddress"], CHANNEL_NIC.mac);
    assert_eq!(
        ethernets["eth0"]["dhcp4-overrides"],
        json!({ "use-dns": false, "use-routes": false })
    );
    assert_eq!(ethernets["eth1"]["match"]["macaddress"], DATA_NIC.mac);
    assert_eq!(
        ethernets["eth1"]["addresses"],
        json!(["192.0.2.2/24", "fd00::2/64"])
    );
    assert_eq!(
        ethernets["eth1"]["nameservers"]["addresses"],
        json!(["192.0.2.1"])
    );
}

#[test]
fn a_recipe_reads_and_writes_by_base_name_and_refuses_unknown_fields() {
    let recipe: Recipe = serde_json::from_value(json!({ "base": "ubuntu-26.04" })).unwrap();
    assert_eq!(recipe, Recipe::from(Base::Ubuntu2604));
    assert_eq!(
        serde_json::to_value(&recipe).unwrap(),
        json!({ "base": "ubuntu-26.04" })
    );
    assert_eq!(
        serde_json::to_value(layered(&["jq"], Some("true"))).unwrap(),
        json!({ "base": "alpine-3.24", "packages": ["jq"], "script": "true" })
    );
    assert!(serde_json::from_value::<Recipe>(json!({ "base": "debian-13" })).is_err());
    assert!(serde_json::from_value::<Recipe>(json!({ "base": "alpine-3.24", "size": 1 })).is_err());
}
