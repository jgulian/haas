#!/bin/sh
set -eu

# BusyBox's ip lacks the protocol-based routing rules used below.
ip -V >/dev/null 2>&1 || {
    echo 'Relay networking requires iproute2 in the guest' >&2
    exit 1
}

# eth0 is QEMU's ordinary network; eth1 connects to our host-side relay.
# The guest uses .2 and the relay answers as the gateway at .1.
ip link set eth1 up
ip -4 addr replace 192.0.2.2/24 dev eth1

# Table 100 is separate from the main routing table, leaving its defaults intact.
# Include the gateway's subnet and select the data-NIC address as the source.
# "replace" also permits rerunning boot setup without duplicate addresses or routes.
ip -4 route replace 192.0.2.0/24 dev eth1 src 192.0.2.2 table 100
ip -4 route replace default via 192.0.2.1 dev eth1 src 192.0.2.2 table 100

# Replies to connections accepted on the management NIC retain their route.
# In particular, SSH replies have a source in QEMU's 10.0.2.0/24 subnet.
# Lower rule numbers run first: this exception precedes the TCP rule at 110.
# Check before adding rules so repeated setup does not create duplicates.
if ! ip -4 rule show | grep -q '^100:.*from 10.0.2.0/24 lookup main'; then
    ip -4 rule add priority 100 from 10.0.2.0/24 lookup main
fi

# Loose reverse-path validation allows replies arriving on the data NIC.
# Strict validation could drop them because the main return route uses eth0.
sysctl -q -w net.ipv4.conf.eth1.rp_filter=2

# Other nonlocal IPv4 TCP traffic uses the relay, regardless of destination.
# UDP falls through to the main table; IPv6 rules are untouched by "-4".
# The kernel's priority-0 local rule still handles loopback and local addresses.
if ! ip -4 rule show | grep -q '^110:.*ipproto tcp lookup 100'; then
    ip -4 rule add priority 110 ipproto tcp lookup 100
fi

# The relay answers DNS at the gateway, over UDP and TCP.
# dhcpcd's resolv.conf hook would restore QEMU's DNS on every eth0 lease event.
# Its enter hook runs first on each event, so it can skip that hook without a
# restart of dhcpcd, whose eth0 lease carries SSH.
printf '%s\n' 'skip_hooks="$skip_hooks resolv.conf"' > /etc/dhcpcd.enter-hook
printf 'nameserver 192.0.2.1\n' > /etc/resolv.conf
