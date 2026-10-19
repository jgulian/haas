# Sourced by every bake on Ubuntu.

export DEBIAN_FRONTEND=noninteractive

install() {
    apt-get update -q
    apt-get install -q -y --no-install-recommends "$@"
}

# The base image: snapd spends 40 seconds of every boot seeding snaps it can't reach, and the
# apt timers would take the package lock a workspace's setup script needs. systemd starts the
# guest agent whenever its port appears; the build checks it now.
base() {
    apt-get purge -q -y --auto-remove snapd unattended-upgrades
    systemctl disable apt-daily.timer apt-daily-upgrade.timer
    install "$@"
    systemctl start qemu-guest-agent
}
