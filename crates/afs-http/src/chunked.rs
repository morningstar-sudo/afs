use crate::ParseError;

const MAX_LINE: usize = 1024;
const MAX_TRAILERS: usize = 8 * 1024;

#[derive(Debug, PartialEq)]
pub enum ChunkEvent<'a> {
    /// Call again once there is more input after the bytes used so far.
    NeedMore,
    /// A chunk begins. The one with length 0 is the last.
    Chunk {
        len: u64,
        signature: Option<[u8; 32]>,
    },
    Data(&'a [u8]),
    End {
        trailers: Vec<(String, String)>,
        signature: Option<[u8; 32]>,
    },
}

/// Decodes HTTP `chunked` bodies, and the `aws-chunked` format, which is the
/// same with a signature added to each chunk.
pub struct ChunkDecoder(State);

enum State {
    Size,
    Data(u64),
    /// The CRLF after the data of a chunk.
    DataEnd,
    Trailers(Vec<(String, String)>, Option<[u8; 32]>, usize),
    Done,
}

impl Default for ChunkDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl ChunkDecoder {
    pub fn new() -> Self {
        ChunkDecoder(State::Size)
    }

    /// How much of the current chunk is still to come.
    pub fn data_left(&self) -> u64 {
        match self.0 {
            State::Data(left) => left,
            _ => 0,
        }
    }

    /// Notes that `n` bytes of the current chunk, no more than `data_left`,
    /// were read without `step`.
    pub fn skip_data(&mut self, n: u64) {
        if let State::Data(left) = &mut self.0 {
            *left -= n;
            if *left == 0 {
                self.0 = State::DataEnd;
            }
        }
    }

    /// Returns the number of input bytes used up, and what they were.
    pub fn step<'a>(&mut self, input: &'a [u8]) -> Result<(usize, ChunkEvent<'a>), ParseError> {
        let mut used = 0;
        loop {
            let rest = &input[used..];
            match &mut self.0 {
                State::Size => {
                    let Some(line) = take_line(rest, MAX_LINE)? else {
                        return Ok((used, ChunkEvent::NeedMore));
                    };
                    let (len, signature) = parse_size(line)?;
                    self.0 = match len {
                        0 => State::Trailers(Vec::new(), None, 0),
                        _ => State::Data(len),
                    };
                    return Ok((used + line.len() + 2, ChunkEvent::Chunk { len, signature }));
                }
                State::Data(left) => {
                    if rest.is_empty() {
                        return Ok((used, ChunkEvent::NeedMore));
                    }
                    let n = usize::try_from(*left).unwrap_or(usize::MAX).min(rest.len());
                    *left -= n as u64;
                    if *left == 0 {
                        self.0 = State::DataEnd;
                    }
                    return Ok((used + n, ChunkEvent::Data(&rest[..n])));
                }
                State::DataEnd => match rest {
                    [b'\r', b'\n', ..] => {
                        used += 2;
                        self.0 = State::Size;
                    }
                    [] | [b'\r'] => return Ok((used, ChunkEvent::NeedMore)),
                    _ => return Err(ParseError::Malformed),
                },
                State::Trailers(trailers, signature, size) => {
                    let Some(line) = take_line(rest, MAX_TRAILERS)? else {
                        return Ok((used, ChunkEvent::NeedMore));
                    };
                    used += line.len() + 2;
                    if line.is_empty() {
                        let end = ChunkEvent::End {
                            trailers: std::mem::take(trailers),
                            signature: *signature,
                        };
                        self.0 = State::Done;
                        return Ok((used, end));
                    }
                    *size += line.len();
                    if *size > MAX_TRAILERS {
                        return Err(ParseError::Malformed);
                    }
                    let line = str::from_utf8(line).map_err(|_| ParseError::Malformed)?;
                    let (name, value) = line.split_once(':').ok_or(ParseError::Malformed)?;
                    let (name, value) = (name.trim().to_ascii_lowercase(), value.trim());
                    if name == "x-amz-trailer-signature" {
                        let sig = unhex(value.as_bytes()).ok_or(ParseError::Malformed)?;
                        *signature = Some(sig);
                    } else {
                        trailers.push((name, value.to_owned()));
                    }
                }
                State::Done => return Ok((used, ChunkEvent::NeedMore)),
            }
        }
    }
}

/// The bytes before the first CRLF, or `None` if it has not arrived yet.
fn take_line(input: &[u8], max: usize) -> Result<Option<&[u8]>, ParseError> {
    let window = &input[..input.len().min(max + 2)];
    match window.iter().position(|&b| b == b'\n') {
        Some(i) if i > 0 && window[i - 1] == b'\r' => Ok(Some(&window[..i - 1])),
        Some(_) => Err(ParseError::Malformed),
        None if input.len() > max + 1 => Err(ParseError::Malformed),
        None => Ok(None),
    }
}

fn parse_size(line: &[u8]) -> Result<(u64, Option<[u8; 32]>), ParseError> {
    let line = str::from_utf8(line).map_err(|_| ParseError::Malformed)?;
    let (size, extensions) = line.split_once(';').unwrap_or((line, ""));
    if !(1..=16).contains(&size.len()) || !size.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ParseError::Malformed);
    }
    let len = u64::from_str_radix(size, 16).map_err(|_| ParseError::Malformed)?;
    let signature = match extensions.strip_prefix("chunk-signature=") {
        Some(hex) => Some(unhex(hex.as_bytes()).ok_or(ParseError::Malformed)?),
        None => None,
    };
    Ok((len, signature))
}

fn unhex(s: &[u8]) -> Option<[u8; 32]> {
    let s: &[u8; 64] = s.try_into().ok()?;
    let mut out = [0; 32];
    for (i, o) in out.iter_mut().enumerate() {
        let hi = char::from(s[2 * i]).to_digit(16)?;
        let lo = char::from(s[2 * i + 1]).to_digit(16)?;
        *o = (hi << 4 | lo) as u8;
    }
    Some(out)
}
