use httparse::Status;

const MAX_HEADERS: usize = 64;

pub(super) struct Head {
    pub(super) length: usize,
    pub(super) method: String,
    pub(super) path: String,
    pub(super) headers: Vec<(String, String)>,
}

impl Head {
    pub(super) fn parse(received: &[u8]) -> Result<Option<Head>, u16> {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut parsed = httparse::Request::new(&mut headers);
        let length = match parsed.parse(received).map_err(|_| 400_u16)? {
            Status::Complete(length) => length,
            Status::Partial => return Ok(None),
        };
        let headers = parsed
            .headers
            .iter()
            .map(|header| {
                let value = str::from_utf8(header.value).map_err(|_| 400_u16)?;
                Ok((header.name.to_owned(), value.to_owned()))
            })
            .collect::<Result<Vec<_>, u16>>()?;

        Ok(Some(Head {
            length,
            method: parsed.method.expect("A whole head has a method").to_owned(),
            path: parsed.path.expect("A whole head has a path").to_owned(),
            headers,
        }))
    }

    pub(super) fn content_length(&self) -> Result<usize, u16> {
        let header = |wanted: &str| {
            self.headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
                .map(|(_, value)| value)
        };
        if header("transfer-encoding").is_some() {
            return Err(501);
        }

        match header("content-length") {
            Some(length) => length.parse().map_err(|_| 400),
            None => Ok(0),
        }
    }
}
