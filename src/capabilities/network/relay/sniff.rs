//! Reading the name a guest's TCP connection is for from its first bytes: the server name of a
//! TLS ClientHello, or the `Host` of an HTTP request. Start at [`Sniffed::from_first_bytes`].
#[cfg(test)]
mod tests;

use std::net::IpAddr;

use tls_parser::{
    SNIType, TlsExtension, TlsExtensionType, TlsMessage, TlsMessageHandshake, nom,
    parse_tls_client_hello_extensions, parse_tls_plaintext,
};

/// The first byte of a TLS handshake record.
const TLS_HANDSHAKE: u8 = 0x16;

/// The ClientHello extension that hides the real server name in an encrypted inner hello.
const ENCRYPTED_CLIENT_HELLO: TlsExtensionType = TlsExtensionType(0xfe0d);

/// The request headers read before giving up on finding `Host`.
const MAX_HEADERS: usize = 64;

/// What a connection's first bytes say about its name.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Sniffed {
    /// More bytes could still name it.
    Incomplete,
    /// The connection is for this host name.
    Named(String),
    /// The connection carries no name the relay can read: it is neither TLS nor HTTP, names an
    /// IP address, or hides its name with Encrypted Client Hello.
    Nameless,
}

impl Sniffed {
    /// Reads `bytes`, everything the guest has sent so far on one connection.
    pub(super) fn from_first_bytes(bytes: &[u8]) -> Self {
        match bytes.first() {
            None => Self::Incomplete,
            Some(&TLS_HANDSHAKE) => Self::tls(bytes),
            Some(_) => Self::http(bytes),
        }
    }

    /// The server name of a ClientHello in the first TLS record.
    fn tls(bytes: &[u8]) -> Self {
        let record = match parse_tls_plaintext(bytes) {
            Ok((_, record)) => record,
            Err(nom::Err::Incomplete(_)) => return Self::Incomplete,
            Err(_) => return Self::Nameless,
        };
        let Some(TlsMessage::Handshake(TlsMessageHandshake::ClientHello(hello))) =
            record.msg.first()
        else {
            return Self::Nameless;
        };
        let Ok((_, extensions)) = parse_tls_client_hello_extensions(hello.ext.unwrap_or_default())
        else {
            return Self::Nameless;
        };

        let mut name = None;
        for extension in &extensions {
            match extension {
                TlsExtension::Unknown(ENCRYPTED_CLIENT_HELLO, _) => return Self::Nameless,
                TlsExtension::SNI(names) => {
                    name = names
                        .iter()
                        .find(|(kind, _)| *kind == SNIType::HostName)
                        .and_then(|(_, name)| std::str::from_utf8(name).ok());
                }
                _ => {}
            }
        }

        name.map_or(Self::Nameless, Self::named)
    }

    /// The `Host` of an HTTP/1 request, without its port.
    fn http(bytes: &[u8]) -> Self {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        match request.parse(bytes) {
            Ok(httparse::Status::Partial) => Self::Incomplete,
            Ok(httparse::Status::Complete(_)) => request
                .headers
                .iter()
                .find(|header| header.name.eq_ignore_ascii_case("host"))
                .and_then(|header| std::str::from_utf8(header.value).ok())
                .map_or(Self::Nameless, |host| {
                    if host.starts_with('[') {
                        // An IPv6 literal, which carries no name.
                        return Self::Nameless;
                    }

                    Self::named(host.split_once(':').map_or(host, |(name, _)| name))
                }),
            Err(_) => Self::Nameless,
        }
    }

    /// `name`, unless it is empty or an IP address.
    fn named(name: &str) -> Self {
        if name.is_empty() || name.parse::<IpAddr>().is_ok() {
            Self::Nameless
        } else {
            Self::Named(name.to_owned())
        }
    }
}
