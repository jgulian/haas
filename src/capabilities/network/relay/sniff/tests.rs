use super::Sniffed;

/// A TLS record holding a ClientHello with `extensions`, each a type and its data.
fn client_hello(extensions: &[(u16, Vec<u8>)]) -> Vec<u8> {
    let mut encoded = Vec::new();
    for (kind, data) in extensions {
        encoded.extend_from_slice(&kind.to_be_bytes());
        encoded.extend_from_slice(&(data.len() as u16).to_be_bytes());
        encoded.extend_from_slice(data);
    }

    let mut body = vec![0x03, 0x03];
    body.extend_from_slice(&[7; 32]);
    body.push(0);
    body.extend_from_slice(&[0, 2, 0x13, 0x01]);
    body.extend_from_slice(&[1, 0]);
    body.extend_from_slice(&(encoded.len() as u16).to_be_bytes());
    body.extend_from_slice(&encoded);

    let mut handshake = vec![1];
    handshake.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
    handshake.extend_from_slice(&body);

    let mut record = vec![0x16, 0x03, 0x01];
    record.extend_from_slice(&(handshake.len() as u16).to_be_bytes());
    record.extend_from_slice(&handshake);
    record
}

/// A server name extension naming `name`.
fn server_name(name: &str) -> (u16, Vec<u8>) {
    let mut entry = vec![0];
    entry.extend_from_slice(&(name.len() as u16).to_be_bytes());
    entry.extend_from_slice(name.as_bytes());
    let mut data = (entry.len() as u16).to_be_bytes().to_vec();
    data.extend_from_slice(&entry);
    (0, data)
}

#[test]
fn a_client_hello_is_named_by_its_server_name() {
    let hello = client_hello(&[(10, vec![0, 2, 0, 29]), server_name("pypi.org")]);

    assert_eq!(
        Sniffed::from_first_bytes(&hello),
        Sniffed::Named("pypi.org".into())
    );
}

#[test]
fn a_client_hello_split_across_segments_waits_for_the_rest() {
    let hello = client_hello(&[server_name("pypi.org")]);

    assert_eq!(Sniffed::from_first_bytes(&[]), Sniffed::Incomplete);
    for length in [1, 5, hello.len() - 1] {
        assert_eq!(
            Sniffed::from_first_bytes(&hello[..length]),
            Sniffed::Incomplete
        );
    }
}

#[test]
fn a_client_hello_without_a_server_name_is_nameless() {
    assert_eq!(
        Sniffed::from_first_bytes(&client_hello(&[])),
        Sniffed::Nameless
    );
}

#[test]
fn an_encrypted_client_hello_is_nameless() {
    let hello = client_hello(&[server_name("public.example.com"), (0xfe0d, vec![1, 2, 3])]);

    assert_eq!(Sniffed::from_first_bytes(&hello), Sniffed::Nameless);
}

#[test]
fn a_server_name_that_is_an_address_is_nameless() {
    let hello = client_hello(&[server_name("10.0.0.5")]);

    assert_eq!(Sniffed::from_first_bytes(&hello), Sniffed::Nameless);
}

#[test]
fn an_http_request_is_named_by_its_host() {
    let request = b"GET /simple/ HTTP/1.1\r\nhost: pypi.org:8080\r\nAccept: */*\r\n\r\n";

    assert_eq!(
        Sniffed::from_first_bytes(request),
        Sniffed::Named("pypi.org".into())
    );
    assert_eq!(
        Sniffed::from_first_bytes(&request[..30]),
        Sniffed::Incomplete
    );
}

#[test]
fn an_http_request_for_an_address_is_nameless() {
    for host in ["10.0.0.5:80", "[::1]:80", "[::1]"] {
        let request = format!("GET / HTTP/1.1\r\nHost: {host}\r\n\r\n");
        assert_eq!(
            Sniffed::from_first_bytes(request.as_bytes()),
            Sniffed::Nameless,
            "{host}"
        );
    }
}

#[test]
fn an_http_request_without_a_host_is_nameless() {
    assert_eq!(
        Sniffed::from_first_bytes(b"GET / HTTP/1.0\r\n\r\n"),
        Sniffed::Nameless
    );
}

#[test]
fn other_protocols_are_nameless() {
    assert_eq!(
        Sniffed::from_first_bytes(b"SSH-2.0-OpenSSH_9.9\r\n"),
        Sniffed::Nameless
    );
    assert_eq!(
        Sniffed::from_first_bytes(&[0x16, 0x03, 0x01, 0x00, 0x02, 0x02, 0x00]),
        Sniffed::Nameless
    );
}
