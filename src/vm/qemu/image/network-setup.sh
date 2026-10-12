#!/bin/sh
set -eu

# eth0 is QEMU's restricted network, which carries only SSH from the host.
# eth1 connects to our host-side relay, the guest's only way out.
# The guest uses .2 and the relay answers as the gateway at .1.
# "replace" lets every boot rerun this without duplicate addresses or routes.
ip link set eth1 up
ip -4 addr replace 192.0.2.2/24 dev eth1

# dhcpcd also installs a default route through eth0, which leads nowhere.
# A lower metric puts the relay first without restarting dhcpcd, whose eth0
# lease carries SSH. SSH replies keep using eth0's own subnet route.
ip -4 route replace default via 192.0.2.1 dev eth1 metric 1

# IPv6 uses a unique local prefix, so the guest still prefers IPv4 for names
# that have both, and uses IPv6 mainly where it's the only way.
ip -6 addr replace fd00::2/64 dev eth1
ip -6 route replace default via fd00::1 dev eth1 metric 1

# The relay answers DNS at the gateway, over UDP and TCP.
# dhcpcd's resolv.conf hook would restore QEMU's DNS on every eth0 lease event.
# Its enter hook runs first on each event, so it can skip that hook without a
# restart of dhcpcd.
printf '%s\n' 'skip_hooks="$skip_hooks resolv.conf"' > /etc/dhcpcd.enter-hook
printf 'nameserver 192.0.2.1\n' > /etc/resolv.conf
