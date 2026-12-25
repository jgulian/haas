use smoltcp::wire::{IpAddress, Ipv4Packet, TcpPacket};

use super::{ETHERNET_HEADER, Frame, GSO_TCPV4, NEEDS_CHECKSUM, VNET_HEADER, read};

#[test]
fn a_tcp_packet_left_to_the_card_is_split_into_packets_with_checksums() {
    let payload: Vec<u8> = (0..=255).cycle().take(2500).collect();
    let mut frame = vec![0; VNET_HEADER + ETHERNET_HEADER + 40];
    frame[0] = NEEDS_CHECKSUM;
    frame[1] = GSO_TCPV4;
    frame[4..6].copy_from_slice(&1000u16.to_ne_bytes());
    frame[VNET_HEADER + 12] = 0x08;
    let packet = &mut frame[VNET_HEADER + ETHERNET_HEADER..];
    // An IPv4 header of 20 bytes, then a TCP header of 20 bytes with FIN.
    packet[0] = 0x45;
    packet[2..4].copy_from_slice(&2540u16.to_be_bytes());
    packet[9] = 6;
    packet[12..20].copy_from_slice(&[10, 0, 0, 1, 10, 0, 0, 2]);
    packet[32] = 0x50;
    packet[33] = 0x11;
    frame.extend(&payload);

    let Frame::Packets(packets) = read(&mut frame) else {
        panic!("An IPv4 frame holds packets");
    };

    let address = |host| IpAddress::v4(10, 0, 0, host);
    let mut carried: Vec<u8> = Vec::new();
    let mut segments = Vec::new();
    for packet in &packets {
        let ip = Ipv4Packet::new_checked(&packet[..]).unwrap();
        let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
        assert!(ip.verify_checksum());
        assert!(tcp.verify_checksum(&address(1), &address(2)));
        segments.push((usize::from(ip.total_len()), tcp.seq_number().0, tcp.fin()));
        carried.extend(tcp.payload());
    }
    assert_eq!(
        segments,
        [(1040, 0, false), (1040, 1000, false), (540, 2000, true)]
    );
    assert_eq!(carried, payload);
}
