const TLS_HANDSHAKE: u8 = 0x16;
const CLIENT_HELLO: u8 = 0x01;
const SERVER_NAME_EXTENSION: u16 = 0x0000;
const HOST_NAME: u8 = 0x00;
/// The length of a TLS record's header, which ends with the record's length.
const TLS_RECORD_HEADER: usize = 5;

/// What the first bytes a guest sends on a TCP connection say about the host
/// it's for.
pub(crate) enum RequestedHost {
    /// The host the server name of a TLS ClientHello, or the `Host` header of
    /// an HTTP request, names.
    Named(String),
    /// The bytes so far don't say yet.
    NeedsMore,
    /// The bytes are neither a TLS ClientHello with a server name nor an HTTP
    /// request with a `Host` header.
    Unnamed,
}

/// Reads the big-endian fields of a TLS message off the front of its bytes.
struct Reader<'a>(&'a [u8]);

impl RequestedHost {
    /// What `first_bytes` say. A ClientHello is read only from a first record
    /// that holds it whole.
    pub(crate) fn of(first_bytes: &[u8]) -> RequestedHost {
        if first_bytes.first() == Some(&TLS_HANDSHAKE) {
            let Some(header) = first_bytes.get(..TLS_RECORD_HEADER) else {
                return RequestedHost::NeedsMore;
            };
            let length = usize::from(u16::from_be_bytes([header[3], header[4]]));
            let Some(record) = first_bytes.get(TLS_RECORD_HEADER..TLS_RECORD_HEADER + length)
            else {
                return RequestedHost::NeedsMore;
            };

            return server_name(record).map_or(RequestedHost::Unnamed, RequestedHost::Named);
        }

        if first_bytes
            .first()
            .is_some_and(|byte| !byte.is_ascii_uppercase())
        {
            return RequestedHost::Unnamed;
        }
        let Some(end) = first_bytes
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        else {
            return RequestedHost::NeedsMore;
        };

        str::from_utf8(&first_bytes[..end])
            .ok()
            .and_then(host_header)
            .map_or(RequestedHost::Unnamed, RequestedHost::Named)
    }
}

impl<'a> Reader<'a> {
    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;

        Some(taken)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))
    }

    /// Takes the bytes a one-byte length before them counts.
    fn u8_prefixed(&mut self) -> Option<&'a [u8]> {
        let length = self.u8()?;
        self.take(usize::from(length))
    }

    /// Takes the bytes a two-byte length before them counts.
    fn u16_prefixed(&mut self) -> Option<&'a [u8]> {
        let length = self.u16()?;
        self.take(usize::from(length))
    }

    /// Takes the bytes a three-byte length before them counts.
    fn u24_prefixed(&mut self) -> Option<&'a [u8]> {
        let [high, middle, low] = self.take(3)?.try_into().ok()?;
        self.take(usize::from_be_bytes([0, 0, 0, 0, 0, high, middle, low]))
    }
}

/// The host name in the server name extension of the ClientHello that the
/// handshake `record` starts with.
fn server_name(record: &[u8]) -> Option<String> {
    let mut record = Reader(record);
    if record.u8()? != CLIENT_HELLO {
        return None;
    }
    let mut hello = Reader(record.u24_prefixed()?);
    // The protocol version and the random.
    hello.take(2 + 32)?;
    // The session ID, the cipher suites and the compression methods.
    hello.u8_prefixed()?;
    hello.u16_prefixed()?;
    hello.u8_prefixed()?;

    let mut extensions = Reader(hello.u16_prefixed()?);
    while !extensions.0.is_empty() {
        let kind = extensions.u16()?;
        let mut extension = Reader(extensions.u16_prefixed()?);
        if kind != SERVER_NAME_EXTENSION {
            continue;
        }
        let mut names = Reader(extension.u16_prefixed()?);
        while !names.0.is_empty() {
            let kind = names.u8()?;
            let name = names.u16_prefixed()?;
            if kind == HOST_NAME {
                return String::from_utf8(name.to_vec()).ok();
            }
        }
    }

    None
}

/// The host, without a port, that the `Host` header of the HTTP request
/// `head` names.
fn host_header(head: &str) -> Option<String> {
    head.split("\r\n").skip(1).find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if !name.trim().eq_ignore_ascii_case("host") {
            return None;
        }
        let value = value.trim();

        Some(
            value
                .split_once(':')
                .map_or(value, |(host, _port)| host)
                .to_owned(),
        )
    })
}
