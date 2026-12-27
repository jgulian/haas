use std::net::SocketAddrV4;

use serde::{Deserialize, Serialize};
use smoltcp::socket::tcp;
use smoltcp::wire::{IpProtocol, Ipv4Packet, TcpPacket, TcpSeqNumber};

use crate::exchange::{Exchange, Exchanges};

/// A connection the guest opened to HaaS Control's HTTP port, as it's saved.
/// Its sequence numbers are the ones the guest knows.
#[derive(Serialize, Deserialize)]
pub(crate) struct SavedConnection {
    /// The packet the guest opened it with.
    #[serde(with = "serde_bytes")]
    opening: Vec<u8>,
    /// The sequence number of the next byte the guest sends.
    from_guest: i32,
    /// The sequence number of the first byte the guest hasn't acknowledged.
    to_guest: i32,
    /// What the guest sent from the start of its request in progress.
    #[serde(with = "serde_bytes")]
    received: Vec<u8>,
    /// Where in `received` the request in progress ends, once it's whole.
    request_end: Option<usize>,
    /// The exchange of the request in progress, once it has one.
    pub(crate) exchange: Option<Exchange>,
    /// How many bytes of the response to it the guest has acknowledged.
    response_acknowledged: usize,
}

/// A connection the guest opened to HaaS Control's HTTP port, with what a save
/// needs of the request in progress on it. A restored one reads that request
/// again from its start and drops the part of the response the guest has, so
/// whoever serves it starts over without the guest noticing. That relies on the
/// response being the same again, which one from an [`Exchange`]'s reply is.
///
/// The guest is taken to wait for the response to a request before it sends the
/// next one. One that doesn't may have its next request cut off by a restore.
pub(crate) struct ServedConnection {
    /// The packet the guest opened it with.
    opening: Vec<u8>,
    /// What's added to a sequence number of the socket's to give the one the
    /// guest knows. It's 0 until a restore, which gives it a new socket.
    sequence_offset: i32,
    /// The sequence number of the next byte taken from the socket.
    from_guest: TcpSeqNumber,
    /// The sequence number, as the guest knows it, of the next byte put into the
    /// socket.
    to_guest: TcpSeqNumber,
    /// What was taken from the socket from the start of the request in progress.
    received: Vec<u8>,
    /// How much of `received` was read, which is all of it unless it's being
    /// read again.
    read: usize,
    /// Where in `received` the request in progress ends, once it's whole.
    /// Nothing is read past it until the guest has the response.
    request_end: Option<usize>,
    /// The exchange of the request in progress, once it has one.
    exchange: Option<u64>,
    /// Whether the response to the request in progress is being written.
    responding: bool,
    /// How many bytes of that response were put into the socket, or into the one
    /// before the restore and acknowledged.
    response_sent: usize,
    /// How many bytes of that response were written, which is all that were sent
    /// unless it's being written again.
    response_written: usize,
}

impl ServedConnection {
    /// The connection the guest opens with the packet `opening`.
    pub(crate) fn open(opening: Vec<u8>) -> ServedConnection {
        let sequence_number = segment(&opening).seq_number();

        ServedConnection {
            opening,
            sequence_offset: 0,
            from_guest: sequence_number + 1,
            to_guest: TcpSeqNumber::default(),
            received: Vec::new(),
            read: 0,
            request_end: None,
            exchange: None,
            responding: false,
            response_sent: 0,
            response_written: 0,
        }
    }

    /// The `saved` connection, whose exchange is now `exchange`. Its new socket
    /// has to be opened with [`Self::opening_again`] and
    /// [`Self::accepting_again`].
    pub(crate) fn restore(saved: SavedConnection, exchange: Option<u64>) -> ServedConnection {
        ServedConnection {
            opening: saved.opening,
            sequence_offset: 0,
            from_guest: TcpSeqNumber(saved.from_guest),
            to_guest: TcpSeqNumber(saved.to_guest),
            received: saved.received,
            read: 0,
            request_end: saved.request_end,
            exchange,
            responding: false,
            response_sent: saved.response_acknowledged,
            response_written: 0,
        }
    }

    /// What to save of the connection, whose socket is `socket`. It's `None` for
    /// one a restore can't go on with: one that isn't open both ways, or whose
    /// response in progress isn't from an exchange.
    pub(crate) fn save(
        &self,
        socket: &mut tcp::Socket,
        exchanges: &Exchanges,
    ) -> Option<SavedConnection> {
        if socket.state() != tcp::State::Established || self.responding && self.exchange.is_none() {
            return None;
        }
        let mut unread = vec![0; socket.recv_queue()];
        socket
            .peek_slice(&mut unread)
            .expect("A socket's received bytes can be peeked at");
        let unacknowledged = socket.send_queue();

        Some(SavedConnection {
            opening: self.opening.clone(),
            from_guest: (self.from_guest + unread.len()).0,
            to_guest: (self.to_guest - unacknowledged).0,
            received: [&self.received[..], &unread].concat(),
            request_end: self.request_end,
            exchange: self.exchange.and_then(|id| exchanges.get(id)),
            response_acknowledged: self.response_sent - unacknowledged,
        })
    }

    /// Whether it's the connection from `guest` to `destination`.
    pub(crate) fn connects(&self, guest: SocketAddrV4, destination: SocketAddrV4) -> bool {
        endpoints(&self.opening) == Some((guest, destination))
    }

    /// Where the guest opened it to.
    pub(crate) fn destination(&self) -> SocketAddrV4 {
        let (_, destination) = endpoints(&self.opening).expect("A connection is opened over TCP");

        destination
    }

    /// The packet that opens a restored connection's new socket, as if the guest
    /// sent it just before its next byte.
    pub(crate) fn opening_again(&self) -> Vec<u8> {
        let mut packet = self.opening.clone();
        change_segment(&mut packet, |segment| {
            segment.set_seq_number(self.from_guest - 1);
        });

        packet
    }

    /// The packet that accepts `answer`, the new socket's to
    /// [`Self::opening_again`], after which the socket is open. From then on the
    /// guest's packets fit the new socket, and the socket's fit the guest
    /// ([`Self::on_packet_from_guest`], [`Self::on_packet_to_guest`]).
    pub(crate) fn accepting_again(&mut self, answer: &[u8]) -> Vec<u8> {
        let to_guest = segment(answer).seq_number() + 1;
        self.sequence_offset = self.to_guest.0.wrapping_sub(to_guest.0);
        let mut packet = self.opening.clone();
        change_segment(&mut packet, |segment| {
            segment.set_syn(false);
            segment.set_ack(true);
            segment.set_seq_number(self.from_guest);
            segment.set_ack_number(to_guest);
        });

        packet
    }

    /// Changes `packet`, which the guest sent on the connection, to what the
    /// socket expects.
    pub(crate) fn on_packet_from_guest(&self, packet: &mut [u8]) {
        change_segment(packet, |segment| {
            let acknowledged = segment.ack_number().0.wrapping_sub(self.sequence_offset);
            segment.set_ack_number(TcpSeqNumber(acknowledged));
        });
    }

    /// Changes `packet`, which the socket sends on the connection, to what the
    /// guest expects.
    pub(crate) fn on_packet_to_guest(&mut self, packet: &mut [u8]) {
        change_segment(packet, |segment| {
            let sequence_number = segment.seq_number().0.wrapping_add(self.sequence_offset);
            segment.set_seq_number(TcpSeqNumber(sequence_number));
        });

        // The answer to the opening packet gives where the socket starts.
        let segment = segment(packet);
        if segment.syn() {
            self.to_guest = segment.seq_number() + 1;
        }
    }

    /// Reads up to `most` bytes that were taken from the socket and are to be
    /// read, or read again, now.
    pub(crate) fn read_received(&mut self, most: usize) -> Option<Vec<u8>> {
        let readable = &self.received[self.read..self.request_end.unwrap_or(self.received.len())];
        if readable.is_empty() {
            return None;
        }
        let bytes = readable[..readable.len().min(most)].to_vec();
        self.read += bytes.len();

        Some(bytes)
    }

    /// Whether nothing more is read until the guest has the response to its
    /// request.
    pub(crate) fn request_is_whole(&self) -> bool {
        self.request_end.is_some()
    }

    /// Notes that `bytes` were taken from the socket and read.
    pub(crate) fn on_received(&mut self, bytes: &[u8]) {
        self.from_guest += bytes.len();
        self.received.extend_from_slice(bytes);
        self.read += bytes.len();
    }

    /// Takes up to `length` written bytes of the response as sent, if the guest
    /// has them from before the restore, and gives how many.
    pub(crate) fn skip_sent(&mut self, length: usize) -> usize {
        let skipped = length.min(self.response_sent - self.response_written);
        self.response_written += skipped;

        skipped
    }

    /// Notes that `length` written bytes of the response were put into the
    /// socket.
    pub(crate) fn on_sent(&mut self, length: usize) {
        self.to_guest += length;
        self.response_sent += length;
        self.response_written += length;
    }

    /// The request in progress was read whole. Gives its exchange, which `add`
    /// makes unless the connection was restored with one.
    pub(crate) fn exchange_or_add(&mut self, add: impl FnOnce() -> u64) -> u64 {
        self.request_end.get_or_insert(self.read);

        *self.exchange.get_or_insert_with(add)
    }

    /// The exchange of the request in progress ended without a reply.
    pub(crate) fn on_no_reply(&mut self) {
        self.exchange = None;
    }

    /// The response to the request in progress is written from now on.
    pub(crate) fn on_responding(&mut self) {
        self.request_end.get_or_insert(self.read);
        self.responding = true;
    }

    pub(crate) fn responding(&self) -> bool {
        self.responding
    }

    /// The guest has the whole response, so the next request is in progress.
    /// Gives the exchange that ends.
    pub(crate) fn on_response_delivered(&mut self) -> Option<u64> {
        let request_end = self
            .request_end
            .take()
            .expect("A request is responded to once it was read");
        self.received.drain(..request_end);
        self.read -= request_end;
        self.responding = false;
        self.response_sent = 0;
        self.response_written = 0;

        self.exchange.take()
    }
}

/// Where the TCP segment in `packet` is from and to, or `None` if it isn't one.
pub(crate) fn endpoints(packet: &[u8]) -> Option<(SocketAddrV4, SocketAddrV4)> {
    let ip = Ipv4Packet::new_checked(packet).ok()?;
    if ip.next_header() != IpProtocol::Tcp {
        return None;
    }
    let tcp = TcpPacket::new_checked(ip.payload()).ok()?;

    Some((
        SocketAddrV4::new(ip.src_addr(), tcp.src_port()),
        SocketAddrV4::new(ip.dst_addr(), tcp.dst_port()),
    ))
}

/// The TCP segment in `packet`, which holds one.
fn segment(packet: &[u8]) -> TcpPacket<&[u8]> {
    TcpPacket::new_unchecked(Ipv4Packet::new_unchecked(packet).payload())
}

/// Changes the TCP segment in `packet`, which holds one, with `change`.
fn change_segment(packet: &mut [u8], change: impl FnOnce(&mut TcpPacket<&mut [u8]>)) {
    let mut ip = Ipv4Packet::new_unchecked(packet);
    let (source, destination) = (ip.src_addr().into(), ip.dst_addr().into());
    let mut segment = TcpPacket::new_unchecked(ip.payload_mut());
    change(&mut segment);
    segment.fill_checksum(&source, &destination);
}
