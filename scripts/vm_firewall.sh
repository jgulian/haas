#!/bin/sh
# Keeps workspace VMs off this machine while leaving them the internet. Run as root, once
# per boot (iptables rules don't survive a reboot); running it again changes nothing.
#
# QEMU's user network makes the guest's connections from the QEMU process itself, so they
# look like the host user's own traffic. This gives QEMU its own group: a setgid copy of
# the binary in /usr/local/lib/haas-vm, which haas runs when that directory comes first on
# its PATH. The firewall then rejects new connections from that group to any of this
# machine's addresses (loopback, Docker bridges, the LAN address), except DNS to the local
# resolver, which QEMU uses on the guest's behalf.
set -eu

group=haasvm
directory=/usr/local/lib/haas-vm

getent group "$group" >/dev/null || groupadd --system "$group"
install -d -m 0755 "$directory"
install -m 2755 -g "$group" "$(command -v qemu-system-x86_64)" "$directory/qemu-system-x86_64"

for iptables in iptables ip6tables; do
    for rule in \
        "-p udp --dport 53 -j ACCEPT" \
        "-p tcp --dport 53 -j ACCEPT" \
        "-m addrtype --dst-type LOCAL -m conntrack --ctstate NEW -j REJECT"; do
        # shellcheck disable=SC2086
        set -- OUTPUT -m owner --gid-owner "$group" $rule
        "$iptables" -C "$@" 2>/dev/null || "$iptables" -A "$@"
    done
done

echo "Workspace VMs can reach the internet but not this machine."
