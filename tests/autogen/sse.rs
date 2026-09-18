use super::*;

fn parse(input: &[u8]) -> Result<Vec<String>> {
    let mut parser = Parser::default();
    let mut events = Vec::new();

    for byte in input {
        if let Some(event) = parser.push(*byte)? {
            events.push(event);
        }
    }

    Ok(events)
}

#[test]
fn all_line_endings_multiline_data_and_multiple_events() -> Result<()> {
    for ending in ["\n", "\r", "\r\n"] {
        let input = ["data: café", "data: second", "", "data: third", "", ""].join(ending);
        assert_eq!(parse(input.as_bytes())?, ["café\nsecond", "third"]);
    }

    Ok(())
}

#[test]
fn bom_comments_and_unused_fields() -> Result<()> {
    let input = concat!(
        "\u{feff}: comment\n\n",
        "event: custom\nid: 42\nretry: 1000\nunknown: ignored\n\n",
        "data: value: with colon\ndata:  two spaces\ndata:\n\n",
        "data: \u{feff}retained\n\n",
    );
    assert_eq!(
        parse(input.as_bytes())?,
        ["value: with colon\n two spaces\n", "\u{feff}retained"]
    );
    assert_eq!(parse(b"data\n\n")?, [""]);
    assert!(parse(b"Data: wrong case\n\n").unwrap().is_empty());

    Ok(())
}

#[test]
fn incomplete_event_is_not_dispatched_at_eof() -> Result<()> {
    for input in [b"data: partial".as_slice(), b"data: partial\n"] {
        assert!(parse(input)?.is_empty());
    }
    assert_eq!(parse(b"data: complete\n\ndata: partial")?, ["complete"]);

    Ok(())
}

#[test]
fn invalid_utf8_uses_replacement_characters() -> Result<()> {
    assert_eq!(parse(b"data: a\xffb\n\n")?, ["a\u{fffd}b"]);
    Ok(())
}

#[test]
fn limits_cover_unterminated_lines_and_accumulated_data() {
    let mut parser = Parser {
        line: vec![b'x'; MAX_EVENT_BYTES],
        ..Default::default()
    };
    assert!(parser.push(b'x').is_err());

    let mut parser = Parser {
        data: "x".repeat(MAX_EVENT_BYTES - 1),
        line: b"data: y".to_vec(),
        ..Default::default()
    };
    assert!(parser.push(b'\n').is_err());
}
