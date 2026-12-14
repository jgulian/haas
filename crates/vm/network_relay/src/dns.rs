use std::net::{IpAddr, Ipv4Addr};

use smoltcp::wire::{DnsFlags, DnsOpcode, DnsPacket, DnsQueryType, DnsQuestion, DnsRcode};

use crate::NetworkRelayConfig;

/// The most addresses an answer gives, so it fits the 512 bytes of a DNS
/// message over UDP.
const MOST_ADDRESSES: usize = 8;
/// How long the guest may keep an answer, which is not at all, since the
/// worker's resolver doesn't say.
const TIME_TO_LIVE: u32 = 0;
const CLASS_IN: u16 = 1;
/// A pointer to the question's name, which starts right after the header.
const QUESTION_NAME: [u8; 2] = [0xc0, 0x0c];

/// The answer to `query`, a DNS message a guest sent, which asks one question.
/// A question about a name `config` doesn't allow is refused. The question for
/// an allowed name's IPv4 addresses is answered with those the worker's
/// resolver gives for it, or a server failure if the resolver fails, and any
/// other question with no records. A message that isn't such a query isn't
/// answered.
pub(crate) async fn answer(query: &[u8], config: &NetworkRelayConfig) -> Option<Vec<u8>> {
    let packet = DnsPacket::new_checked(query).ok()?;
    if packet.flags().contains(DnsFlags::RESPONSE)
        || packet.opcode() != DnsOpcode::Query
        || packet.question_count() != 1
    {
        return None;
    }
    let (rest, question) = DnsQuestion::parse(packet.payload()).ok()?;
    let labels = packet
        .parse_name(question.name)
        .map(|label| str::from_utf8(label.ok()?).ok())
        .collect::<Option<Vec<&str>>>()?;

    let name = labels.join(".");

    let (code, addresses) = if !config.allows(&name) {
        (DnsRcode::Refused, Vec::new())
    } else if question.type_ == DnsQueryType::A {
        match resolve(&name).await {
            Some(addresses) => (DnsRcode::NoError, addresses),
            None => (DnsRcode::ServFail, Vec::new()),
        }
    } else {
        (DnsRcode::NoError, Vec::new())
    };

    let mut answer = query[..query.len() - rest.len()].to_vec();
    let flags = DnsFlags::RESPONSE
        | DnsFlags::RECURSION_AVAILABLE
        | (packet.flags() & DnsFlags::RECURSION_DESIRED);
    let flags = flags.bits() | u16::from(u8::from(code));
    answer[2..4].copy_from_slice(&flags.to_be_bytes());
    let mut header = DnsPacket::new_unchecked(&mut answer[..]);
    header.set_answer_record_count(
        u16::try_from(addresses.len()).expect("An answer has at most a few addresses"),
    );
    header.set_authority_record_count(0);
    header.set_additional_record_count(0);
    for address in addresses {
        answer.extend_from_slice(&QUESTION_NAME);
        answer.extend_from_slice(&u16::from(DnsQueryType::A).to_be_bytes());
        answer.extend_from_slice(&CLASS_IN.to_be_bytes());
        answer.extend_from_slice(&TIME_TO_LIVE.to_be_bytes());
        answer.extend_from_slice(&4u16.to_be_bytes());
        answer.extend_from_slice(&address.octets());
    }

    Some(answer)
}

/// The public IPv4 addresses the worker's resolver gives for `name`, at most
/// [`MOST_ADDRESSES`], or `None` if the resolver fails.
pub(crate) async fn resolve(name: &str) -> Option<Vec<Ipv4Addr>> {
    let mut addresses = Vec::new();
    for address in tokio::net::lookup_host((name, 0)).await.ok()? {
        if let IpAddr::V4(address) = address.ip()
            && public(address)
            && !addresses.contains(&address)
        {
            addresses.push(address);
        }
    }
    addresses.truncate(MOST_ADDRESSES);

    Some(addresses)
}

/// Excludes multicast, reserved and non-public special-purpose destinations.
/// See <https://www.iana.org/assignments/iana-ipv4-special-registry/>.
fn public(address: Ipv4Addr) -> bool {
    !address.is_private()
        && !address.is_loopback()
        && !address.is_link_local()
        && !address.is_documentation()
        && !matches!(
            address.octets(),
            [0 | 224..=255, ..]
                | [100, 64..=127, ..]
                | [192, 0, 0, _]
                | [192, 88, 99, _]
                | [198, 18..=19, ..]
        )
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_public_unicast_addresses_can_be_dialed() {
        for address in [
            "0.0.0.0",
            "127.0.0.1",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.1.1",
            "100.64.0.1",
            "169.254.169.254",
            "192.0.2.1",
            "198.18.0.1",
            "224.0.0.1",
            "255.255.255.255",
        ] {
            assert!(!super::public(address.parse().unwrap()), "{address}");
        }
        assert!(super::public([1, 1, 1, 1].into()));
    }
}
