//! The Ethernet frames on a guest's card, each after a virtio-net header, as
//! the guest's IPv4 packets. The guest makes every byte it sends, so what
//! doesn't make sense is dropped.

#[cfg(test)]
mod tests;

use smoltcp::wire::{
    ArpOperation, ArpPacket, ArpRepr, EthernetAddress, EthernetFrame, EthernetProtocol,
    EthernetRepr, IpAddress, IpProtocol, Ipv4Packet, TcpPacket,
};

/// The virtio-net header's bytes: flags, the segmentation type, the headers'
/// length, the segment size, and where the checksum starts and goes, each of
/// the last four two bytes in the host's order.
const VNET_HEADER: usize = 10;
const ETHERNET_HEADER: usize = 14;

/// The header's flag for a checksum the sender left to the card, which holds
/// the pseudo header's sum for now.
const NEEDS_CHECKSUM: u8 = 1;
/// The header's segmentation types, and its flag for a segmented TCP packet
/// with ECN.
const GSO_NONE: u8 = 0;
const GSO_TCPV4: u8 = 1;
const GSO_ECN: u8 = 0x80;

/// The card's MTU, Linux's default.
const MTU: usize = 1500;
/// The smallest segment a TCP packet is split into, which bounds how many
/// packets one frame becomes. Linux sends none smaller.
const SMALLEST_SEGMENT: usize = 8;
/// The largest frame read from the card, with its header: the largest IPv4
/// packet, which a guest leaves to the card to segment.
pub(super) const LARGEST_FRAME: usize = VNET_HEADER + ETHERNET_HEADER + 65535;

/// The MAC address a guest is given for every address it asks about.
const GATEWAY_MAC: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x02]);
/// [`super::GUEST_MAC`] as bytes.
pub(super) const GUEST_MAC: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x01]);

/// What a frame from the guest asks of the worker.
pub(super) enum Frame {
    /// The guest sent these IPv4 packets, each whole with its checksums and
    /// no larger than the MTU. There are none for a frame that's dropped.
    Packets(Vec<Vec<u8>>),
    /// The guest asked for an address's MAC address, and this is the answer to
    /// send it.
    ArpReply(Vec<u8>),
}

/// Reads `frame`, a virtio-net header and the frame the guest sent.
pub(super) fn read(frame: &mut [u8]) -> Frame {
    let dropped = Frame::Packets(Vec::new());
    let Some((header, frame)) = frame.split_first_chunk_mut::<VNET_HEADER>() else {
        return dropped;
    };
    let Ok(ethernet) = EthernetFrame::new_checked(&frame[..]) else {
        return dropped;
    };
    match ethernet.ethertype() {
        EthernetProtocol::Arp => arp_reply(ethernet.payload()).map_or(dropped, Frame::ArpReply),
        EthernetProtocol::Ipv4 => {
            Frame::Packets(ipv4_packets(header, &mut frame[ETHERNET_HEADER..]))
        }
        _ => dropped,
    }
}

/// `packet`, an IPv4 packet with its checksums, as the frame to send the
/// guest, after its virtio-net header.
pub(super) fn to_guest(packet: &[u8]) -> Vec<u8> {
    let mut frame = vec![0; VNET_HEADER + ETHERNET_HEADER];
    EthernetRepr {
        src_addr: GATEWAY_MAC,
        dst_addr: GUEST_MAC,
        ethertype: EthernetProtocol::Ipv4,
    }
    .emit(&mut EthernetFrame::new_unchecked(&mut frame[VNET_HEADER..]));
    frame.extend_from_slice(packet);

    frame
}

/// The answer to `request`, an ARP packet, if it asks for the MAC address of
/// an address that isn't the guest's own. A probe, which has no sender address,
/// isn't answered either, so the guest finds no one else at its address.
fn arp_reply(request: &[u8]) -> Option<Vec<u8>> {
    let request = ArpPacket::new_checked(request).ok()?;
    let ArpRepr::EthernetIpv4 {
        operation: ArpOperation::Request,
        source_hardware_addr,
        source_protocol_addr,
        target_protocol_addr,
        ..
    } = ArpRepr::parse(&request).ok()?
    else {
        return None;
    };
    if source_protocol_addr.is_unspecified() || source_protocol_addr == target_protocol_addr {
        return None;
    }

    let reply = ArpRepr::EthernetIpv4 {
        operation: ArpOperation::Reply,
        source_hardware_addr: GATEWAY_MAC,
        source_protocol_addr: target_protocol_addr,
        target_hardware_addr: source_hardware_addr,
        target_protocol_addr: source_protocol_addr,
    };
    let mut frame = vec![0; VNET_HEADER + ETHERNET_HEADER + reply.buffer_len()];
    let mut ethernet = EthernetFrame::new_unchecked(&mut frame[VNET_HEADER..]);
    EthernetRepr {
        src_addr: GATEWAY_MAC,
        dst_addr: source_hardware_addr,
        ethertype: EthernetProtocol::Arp,
    }
    .emit(&mut ethernet);
    reply.emit(&mut ArpPacket::new_unchecked(ethernet.payload_mut()));

    Some(frame)
}

/// The IPv4 packets in `packet`, a frame's payload, whose offloads `header`
/// describes.
fn ipv4_packets(header: &[u8; VNET_HEADER], packet: &mut [u8]) -> Vec<Vec<u8>> {
    let Ok(ip) = Ipv4Packet::new_checked(&packet[..]) else {
        return Vec::new();
    };
    if ip.version() != 4 || ip.header_len() < 20 {
        return Vec::new();
    }
    // Without the frame's padding.
    let length = usize::from(ip.total_len());
    let packet = &mut packet[..length];
    let field = |at: usize| usize::from(u16::from_ne_bytes([header[at], header[at + 1]]));
    let [flags, gso_type, ..] = *header;

    match gso_type & !GSO_ECN {
        GSO_NONE if length <= MTU => {
            if flags & NEEDS_CHECKSUM != 0 {
                let Some(start) = field(6).checked_sub(ETHERNET_HEADER) else {
                    return Vec::new();
                };
                if finish_checksum(packet, start, start + field(8)).is_none() {
                    return Vec::new();
                }
            }

            vec![packet.to_vec()]
        }
        GSO_TCPV4 => segments(packet, field(4)),
        // The card offers the guest's kernel no other segmentation.
        _ => Vec::new(),
    }
}

/// Finishes the checksum of `packet` that covers it from `start` on and goes at
/// `at`, or gives `None` if those aren't in it.
fn finish_checksum(packet: &mut [u8], start: usize, at: usize) -> Option<()> {
    if start > at || at + 2 > packet.len() {
        return None;
    }
    let words = packet[start..].chunks(2);
    let mut sum: u32 = words
        .map(|word| u32::from(u16::from_be_bytes([word[0], *word.get(1).unwrap_or(&0)])))
        .sum();
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    // UDP takes a checksum of 0 to mean there's none, and 0xffff is the same
    // sum.
    let checksum = match !(sum as u16) {
        0 => 0xffff,
        checksum => checksum,
    };
    packet[at..at + 2].copy_from_slice(&checksum.to_be_bytes());

    Some(())
}

/// Splits `packet`, a TCP packet the guest left to its card to segment, into
/// packets carrying `segment` bytes of it each, as the card would.
fn segments(packet: &[u8], segment: usize) -> Vec<Vec<u8>> {
    let ip = Ipv4Packet::new_unchecked(packet);
    if ip.next_header() != IpProtocol::Tcp || ip.more_frags() || ip.frag_offset() != 0 {
        return Vec::new();
    }
    let Ok(tcp) = TcpPacket::new_checked(ip.payload()) else {
        return Vec::new();
    };
    let ip_header = usize::from(ip.header_len());
    let headers = ip_header + usize::from(tcp.header_len());
    if segment < SMALLEST_SEGMENT || headers + segment > MTU {
        return Vec::new();
    }

    let source = IpAddress::Ipv4(ip.src_addr());
    let destination = IpAddress::Ipv4(ip.dst_addr());
    let payloads = packet[headers..].chunks(segment);
    let count = payloads.len();

    payloads
        .enumerate()
        .map(|(index, payload)| {
            let mut made = [&packet[..headers], payload].concat();
            let length = u16::try_from(made.len()).expect("A segment fits the MTU");
            let mut made_ip = Ipv4Packet::new_unchecked(&mut made[..]);
            made_ip.set_total_len(length);
            made_ip.set_ident(ip.ident().wrapping_add(index as u16));
            made_ip.fill_checksum();
            let mut made_tcp = TcpPacket::new_unchecked(&mut made[ip_header..]);
            made_tcp.set_seq_number(tcp.seq_number() + index * segment);
            made_tcp.set_cwr(tcp.cwr() && index == 0);
            made_tcp.set_fin(tcp.fin() && index == count - 1);
            made_tcp.set_psh(tcp.psh() && index == count - 1);
            made_tcp.fill_checksum(&source, &destination);

            made
        })
        .collect()
}
