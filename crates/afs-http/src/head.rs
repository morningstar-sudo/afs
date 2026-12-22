use httparse::{EMPTY_HEADER, Header, Request, Status};

/// Largest request head accepted, request line and headers together.
pub const MAX_HEAD: usize = 16 * 1024;
const MAX_HEADERS: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyLen {
    None,
    Length(u64),
    Chunked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseError {
    TooLarge,
    Malformed,
}

/// A parsed request head. `path` and `query` are as sent, not decoded.
#[derive(Debug)]
pub struct Head<'b> {
    pub method: &'b str,
    pub path: &'b str,
    pub query: &'b str,
    pub body: BodyLen,
    pub keep_alive: bool,
    headers: [Header<'b>; MAX_HEADERS],
    count: usize,
}

impl<'b> Head<'b> {
    /// The first header with this name, in any letter case.
    pub fn header(&self, name: &str) -> Option<&'b [u8]> {
        self.headers()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v)
    }

    pub fn headers(&self) -> impl Iterator<Item = (&'b str, &'b [u8])> {
        self.headers[..self.count].iter().map(|h| (h.name, h.value))
    }
}

/// Parses one request head from the start of `buf`, and returns it with its
/// length. `Ok(None)` means more bytes are needed.
pub fn parse_head(buf: &[u8]) -> Result<Option<(Head<'_>, usize)>, ParseError> {
    let mut headers = [EMPTY_HEADER; MAX_HEADERS];
    let mut req = Request::new(&mut headers);
    let len = match req.parse(buf) {
        Ok(Status::Complete(n)) if n <= MAX_HEAD => n,
        Ok(Status::Partial) if buf.len() < MAX_HEAD => return Ok(None),
        Ok(_) | Err(httparse::Error::TooManyHeaders) => return Err(ParseError::TooLarge),
        Err(_) => return Err(ParseError::Malformed),
    };
    let (Some(method), Some(target), Some(version)) = (req.method, req.path, req.version) else {
        return Err(ParseError::Malformed);
    };
    if !target.starts_with('/') {
        return Err(ParseError::Malformed);
    }
    let count = req.headers.len();
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut head = Head {
        method,
        path,
        query,
        body: BodyLen::None,
        keep_alive: version == 1,
        headers,
        count,
    };
    read_framing(&mut head)?;
    Ok(Some((head, len)))
}

/// Fills in `body` and `keep_alive`. Anything two HTTP parsers could read in
/// different ways is refused, because that is how requests get smuggled.
fn read_framing(head: &mut Head<'_>) -> Result<(), ParseError> {
    let (mut hosts, mut body, mut close) = (0, BodyLen::None, false);
    for (name, value) in head.headers() {
        if name.eq_ignore_ascii_case("host") {
            hosts += 1;
        } else if name.eq_ignore_ascii_case("content-length") {
            if body != BodyLen::None {
                return Err(ParseError::Malformed);
            }
            body = BodyLen::Length(parse_length(value).ok_or(ParseError::Malformed)?);
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if body != BodyLen::None || !value.eq_ignore_ascii_case(b"chunked") {
                return Err(ParseError::Malformed);
            }
            body = BodyLen::Chunked;
        } else if name.eq_ignore_ascii_case("connection") {
            close |= value
                .split(|&b| b == b',')
                .any(|t| t.trim_ascii().eq_ignore_ascii_case(b"close"));
        }
    }
    if hosts != 1 {
        return Err(ParseError::Malformed);
    }
    head.body = body;
    head.keep_alive &= !close;
    Ok(())
}

fn parse_length(value: &[u8]) -> Option<u64> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    str::from_utf8(value).ok()?.parse().ok()
}
