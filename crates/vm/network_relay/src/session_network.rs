use std::net::Ipv4Addr;

/// The length of the prefix every address on a session's network shares,
/// 10.0.0.0/24.
pub(crate) const PREFIX_LENGTH: u8 = 24;

/// The address of `instance` on its session's network, 10.0.0.N for instance
/// N. Instances past 254 have none, until the caller can give instances their
/// addresses.
pub fn address(instance: usize) -> Option<Ipv4Addr> {
    let host = u8::try_from(instance).ok()?;

    (1..=254)
        .contains(&host)
        .then(|| Ipv4Addr::new(10, 0, 0, host))
}

/// The instance whose [`address`] is `address`, if there is one.
fn owner(address: Ipv4Addr) -> Option<usize> {
    let [10, 0, 0, host] = address.octets() else {
        return None;
    };

    (1..=254).contains(&host).then_some(usize::from(host))
}

/// Where a packet a guest wrote to its tun interface goes.
pub(crate) enum NextHop {
    /// The instance that owns the packet's destination address.
    Instance(usize),
    /// Outside the session's network.
    Outside,
}

/// Where `packet`, which the guest of `instance` wrote to its tun interface,
/// goes: to the owner of its destination address, or outside the session's
/// network if its destination isn't on it. It goes nowhere unless it's an IPv4
/// packet from `instance`'s address to another instance's or outside.
pub(crate) fn next_hop(instance: usize, packet: &[u8]) -> Option<NextHop> {
    let header = packet.get(..20)?;
    if header[0] >> 4 != 4 {
        return None;
    }

    let source: [u8; 4] = header[12..16]
        .try_into()
        .expect("An IPv4 header has a 4-byte source address");
    let destination: [u8; 4] = header[16..20]
        .try_into()
        .expect("An IPv4 header has a 4-byte destination address");
    if Some(Ipv4Addr::from(source)) != address(instance) {
        return None;
    }
    let [10, 0, 0, _] = destination else {
        return Some(NextHop::Outside);
    };
    let owner = owner(Ipv4Addr::from(destination))?;

    (owner != instance).then_some(NextHop::Instance(owner))
}
