//! What an image is built from, as values: a [`Recipe`] names a built-in [`Base`] and, for a
//! user-defined image, the packages and script it adds. Renders everything a build hands the
//! guest, the cloud-init seed and the bake script, and hashes it into the image's ID. Pure: the
//! build in the parent module runs what this renders. Start at [`Recipe::id`].
#[cfg(test)]
mod tests;

use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use utoipa::ToSchema;

use super::super::{
    config::{CHANNEL_NIC, GUEST_UID, GUEST_USER},
    layout::WORKSPACE_LABEL,
};
use crate::{
    capabilities::network::{DATA_NIC, GATEWAY, GATEWAY_V6, GUEST, GUEST_V6, PREFIX, PREFIX_V6},
    vm::{GUEST_WORKSPACE, quote},
};

/// The commands every image has, which the harness tools run. Their packages have the same
/// names on every supported distro.
const CONTRACT_COMMANDS: [&str; 3] = ["bash", "git", "python3"];

/// The guest agent's package on every supported distro; checkpoints freeze the guest through it.
const AGENT_PACKAGE: &str = "qemu-guest-agent";

/// The size of every base image's OS disk; the guest grows its root filesystem to it on its
/// first boot.
pub(super) const DISK_SIZE: &str = "16G";

/// Changes whenever a build step changes in a way the rendered seed and script don't show, so
/// every image built before the change gets a new ID.
const FORMAT: u32 = 1;

/// What stands for the image's SSH public key while its ID is computed: each build makes a new
/// key, which is not part of what the image is.
const KEY_PLACEHOLDER: &str = "<public key>";

/// What an image is built from: a built-in base and, for a user-defined image, the packages and
/// script it adds to the base. A recipe that adds nothing is the base image itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Recipe {
    /// The built-in image this one starts from.
    pub base: Base,
    /// Packages the base's package manager installs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub packages: Vec<String>,
    /// A shell script run once as root while the image is built, after `packages` are
    /// installed. Every workspace built from the image starts from what it leaves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,
}

/// A built-in base image: a distro's cloud image, pinned by URL and SHA-256. The default is
/// the one a workspace boots when neither it nor its host names one.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema, ValueEnum,
)]
pub enum Base {
    #[default]
    #[serde(rename = "alpine-3.24")]
    #[value(name = "alpine-3.24")]
    Alpine324,
    #[serde(rename = "ubuntu-26.04")]
    #[value(name = "ubuntu-26.04")]
    Ubuntu2604,
}

/// How the supported distros differ inside the guest. Everything else about an image is the
/// guest contract every distro meets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Distro {
    Alpine,
    Ubuntu,
}

/// Everything that decides what an image holds, hashed into its ID.
#[derive(Serialize)]
struct Inputs<'a> {
    format: u32,
    /// The parent image's ID for a user-defined image; the pinned cloud image for a base.
    parent: Option<String>,
    cloud_image: Option<&'a str>,
    disk_size: &'static str,
    user_data: String,
    network_config: String,
    bake: String,
}

impl From<Base> for Recipe {
    fn from(base: Base) -> Self {
        Self {
            base,
            packages: Vec::new(),
            script: None,
        }
    }
}

impl Recipe {
    /// The image's ID: the SHA-256, in hex, of everything that decides what the image holds.
    /// Any change to a recipe, to the guest contract or to how it's rendered changes it.
    pub fn id(&self) -> String {
        let parent = self.parent();
        let inputs = Inputs {
            format: FORMAT,
            parent: parent.as_ref().map(Recipe::id),
            cloud_image: parent.is_none().then(|| self.base.sha256()),
            disk_size: DISK_SIZE,
            user_data: self.user_data(KEY_PLACEHOLDER),
            network_config: network_config(),
            bake: self.bake(),
        };
        let bytes = serde_json::to_vec(&inputs).expect("image inputs serialize");

        format!("{:x}", Sha256::digest(bytes))
    }

    /// The image a user-defined image is built on: its base, adding nothing.
    pub(super) fn parent(&self) -> Option<Recipe> {
        (!self.packages.is_empty() || self.script.is_some()).then(|| Recipe::from(self.base))
    }

    /// The command the guest user puts before another to run it as root, without a password.
    pub(super) fn root(&self) -> &'static str {
        match self.base.distro() {
            Distro::Alpine => "doas",
            Distro::Ubuntu => "sudo",
        }
    }

    /// The cloud-init user data: the guest user with `public_key`, the workspace mount, the
    /// runner's session directory and the distro's files. cloud-init reads it as YAML, of which
    /// JSON is a subset.
    pub(super) fn user_data(&self, public_key: &str) -> String {
        let distro = self.base.distro();
        let data = json!({
            "users": [{
                "name": GUEST_USER,
                "uid": GUEST_UID,
                "shell": "/bin/sh",
                "lock_passwd": false,
                "hashed_passwd": "*",
                "ssh_authorized_keys": [public_key],
            }],
            "ssh_pwauth": false,
            "ssh_genkeytypes": ["ed25519"],
            "disable_root": true,
            // Like bootcmd, mounts run before cloud-init creates the SSH user, so SSH readiness
            // implies both.
            "mounts": [[
                format!("LABEL={WORKSPACE_LABEL}"),
                GUEST_WORKSPACE,
                "ext4",
                "defaults,nofail",
                "0",
                "2",
            ]],
            // The workspace runner keeps its sessions in /run/haas; /run is tmpfs, emptied on
            // every boot.
            "bootcmd": [[
                "install",
                "-d",
                "-o",
                GUEST_UID.to_string(),
                "-g",
                GUEST_UID.to_string(),
                "/run/haas",
            ]],
            "write_files": distro.files(),
        });

        format!(
            "#cloud-config\n{}\n",
            serde_json::to_string_pretty(&data).expect("user data serializes")
        )
    }

    /// The script the guest user runs as root, through [`Self::root`], to bake the image once
    /// cloud-init has finished: the distro's guest contract for a base image, or the recipe's
    /// packages and script on top of its parent.
    pub(super) fn bake(&self) -> String {
        let distro = self.base.distro();
        let mut script = format!("set -eu\n{}\n", distro.script());
        if self.parent().is_none() {
            script.push_str(&format!(
                "base {} {AGENT_PACKAGE}\n",
                CONTRACT_COMMANDS.join(" ")
            ));
        }
        if !self.packages.is_empty() {
            let packages: Vec<String> = self.packages.iter().map(|name| quote(name)).collect();
            script.push_str(&format!("install {}\n", packages.join(" ")));
        }
        if let Some(user) = &self.script {
            script.push_str(&format!("sh -c {}\n", quote(user)));
        }

        script
    }

    /// The guest user's check that an image meets the guest contract; the build also checks the
    /// guest agent from the host.
    pub(super) fn contract_check(&self) -> String {
        format!(
            "set -eu\ncommand -v {} >/dev/null\n{} -n true\nmountpoint -q {GUEST_WORKSPACE}\n\
             test -O /run/haas\n",
            CONTRACT_COMMANDS.join(" "),
            self.root(),
        )
    }
}

/// cloud-init's network config, version 2: the network capability's data NIC carries the
/// relay's addresses, routes and DNS; the channel NIC takes only its DHCP address, which carries
/// SSH from the host. Interfaces are matched by their pinned MACs, whatever the distro names
/// them.
pub(super) fn network_config() -> String {
    let data = json!({
        "version": 2,
        "ethernets": {
            "eth0": {
                "match": { "macaddress": CHANNEL_NIC.mac },
                "dhcp4": true,
                "dhcp4-overrides": { "use-dns": false, "use-routes": false },
            },
            "eth1": {
                "match": { "macaddress": DATA_NIC.mac },
                "addresses": [format!("{GUEST}/{PREFIX}"), format!("{GUEST_V6}/{PREFIX_V6}")],
                "routes": [
                    { "to": "0.0.0.0/0", "via": GATEWAY.to_string() },
                    { "to": "::/0", "via": GATEWAY_V6.to_string() },
                ],
                "nameservers": { "addresses": [GATEWAY.to_string()] },
            },
        },
    });

    serde_json::to_string_pretty(&data).expect("network config serializes")
}

/// The cloud-init meta data. The instance ID is the image's, so cloud-init's per-instance setup
/// runs once when the image is baked, again for an image built on it with its own key, and not
/// on the VMs that boot from it.
pub(super) fn meta_data(id: &str) -> String {
    format!("instance-id: {id}\nlocal-hostname: haas-vm\n")
}

impl Base {
    pub(super) fn url(self) -> &'static str {
        match self {
            Self::Alpine324 => {
                "https://dl-cdn.alpinelinux.org/alpine/v3.24/releases/cloud/\
                 generic_alpine-3.24.1-x86_64-bios-cloudinit-r0.qcow2"
            }
            Self::Ubuntu2604 => {
                "https://cloud-images.ubuntu.com/releases/26.04/release-20260927/\
                 ubuntu-26.04-server-cloudimg-amd64.img"
            }
        }
    }

    pub(super) fn sha256(self) -> &'static str {
        match self {
            Self::Alpine324 => "6e2e6fe0572b6632527f268d3659e8fccebda4e1ee470fafe2c4d7b85b6a4df6",
            Self::Ubuntu2604 => "8800651811af9a85465ad1d552add729947bb16488dddb4a9b5305a3d97332b2",
        }
    }

    fn distro(self) -> Distro {
        match self {
            Self::Alpine324 => Distro::Alpine,
            Self::Ubuntu2604 => Distro::Ubuntu,
        }
    }
}

impl Distro {
    /// Shell defining `install`, which installs its arguments as packages, and `base`, which
    /// turns the cloud image into a base image with its arguments installed.
    fn script(self) -> &'static str {
        match self {
            Self::Alpine => include_str!("alpine.sh"),
            Self::Ubuntu => include_str!("ubuntu.sh"),
        }
    }

    /// The files that let the guest user become root, and that keep the channel NIC's DHCP
    /// lease from taking the relay's default route or DNS.
    fn files(self) -> Vec<Value> {
        match self {
            Self::Alpine => vec![
                json!({
                    "path": "/etc/doas.d/haas.conf",
                    "permissions": "0600",
                    "content": format!("permit nopass {GUEST_USER} as root\n"),
                }),
                // Alpine's renderer ignores `dhcp4-overrides`, and dhcpcd would rewrite
                // resolv.conf on every lease event.
                json!({
                    "path": "/etc/dhcpcd.conf",
                    "append": true,
                    "content": "nogateway\nnohook resolv.conf\n",
                }),
                json!({
                    "path": "/etc/resolv.conf",
                    "content": format!("nameserver {GATEWAY}\n"),
                }),
            ],
            Self::Ubuntu => vec![json!({
                "path": "/etc/sudoers.d/haas",
                "permissions": "0440",
                "content": format!("{GUEST_USER} ALL=(ALL) NOPASSWD:ALL\n"),
            })],
        }
    }
}
