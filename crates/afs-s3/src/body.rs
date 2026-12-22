//! Request bodies, read piece by piece and checked on the way.

use afs_auth::{AuthContext, ChunkVerifier, Payload};
use afs_hash::{EMPTY_SHA256, Sha256};
use afs_http::{BodyLen, ChunkDecoder, ChunkEvent, Head};

use crate::conn::Session;
use crate::error::S3Error;

/// Input buffered to decode chunk headers from.
const DECODE_BUFFER: usize = 16 * 1024;
/// An unread rest up to this size is skipped to keep the connection.
const SKIP_MAX: u64 = 64 * 1024;

pub(crate) struct Body<'a> {
    session: &'a mut Session,
    wire: Wire,
    aws: Option<AwsChunks>,
    /// Hash of the content so far, and what it must be in the end.
    sha256: Option<(Sha256, [u8; 32])>,
    len: Option<u64>,
    received: u64,
    trailers: Vec<(String, String)>,
    done: bool,
}

/// How HTTP frames the body, and how far we have read it.
pub(crate) struct Wire {
    framing: Framing,
    /// The client waits for our consent before it sends the body.
    wants_continue: bool,
}

enum Framing {
    Length(u64),
    Chunked(ChunkDecoder),
    End,
}

/// The state of an `aws-chunked` body, which is inside of what HTTP frames.
struct AwsChunks {
    decoder: ChunkDecoder,
    input: Vec<u8>,
    used: usize,
    verifier: Option<ChunkVerifier>,
    signed_trailer: bool,
    /// Hash of the current chunk, and its signature.
    chunk: Option<(Sha256, [u8; 32])>,
}

impl<'a> Body<'a> {
    pub fn new(session: &'a mut Session, head: &Head<'_>) -> Self {
        let framing = match head.body {
            BodyLen::None | BodyLen::Length(0) => Framing::End,
            BodyLen::Length(n) => Framing::Length(n),
            BodyLen::Chunked => Framing::Chunked(ChunkDecoder::new()),
        };
        let expect = head.header("expect").unwrap_or_default();
        Body {
            session,
            len: match framing {
                Framing::End => Some(0),
                Framing::Length(n) => Some(n),
                Framing::Chunked(_) => None,
            },
            wire: Wire {
                framing,
                wants_continue: expect.eq_ignore_ascii_case(b"100-continue"),
            },
            aws: None,
            sha256: None,
            received: 0,
            trailers: Vec::new(),
            done: false,
        }
    }

    /// Sets how the content is protected, once the request is verified.
    pub fn expect(&mut self, auth: &AuthContext, head: &Head<'_>) -> Result<(), S3Error> {
        let (signed, signed_trailer) = match auth.payload {
            Payload::Unsigned => return Ok(()),
            Payload::Sha256(want) => {
                self.sha256 = Some((Sha256::new(), want));
                return Ok(());
            }
            Payload::StreamingSigned => (true, false),
            Payload::StreamingSignedTrailer => (true, true),
            Payload::StreamingUnsignedTrailer => (false, false),
        };
        let len = head
            .header("x-amz-decoded-content-length")
            .ok_or(S3Error::MISSING_CONTENT_LENGTH)?;
        let len = str::from_utf8(len).ok().and_then(|l| l.parse().ok());
        self.len = Some(len.ok_or(S3Error::INVALID_ARGUMENT)?);
        self.aws = Some(AwsChunks {
            decoder: ChunkDecoder::new(),
            input: Vec::new(),
            used: 0,
            verifier: signed.then(|| ChunkVerifier::new(auth)),
            signed_trailer,
            chunk: None,
        });
        Ok(())
    }

    /// The size of the content, when the client tells it in advance.
    pub fn len(&self) -> Option<u64> {
        self.len
    }

    /// Known once the body was read to its end.
    pub fn trailer(&self, name: &str) -> Option<&str> {
        let found = self.trailers.iter().find(|(n, _)| n == name);
        found.map(|(_, value)| value.as_str())
    }

    /// Replaces what is in `buf` with content, up to its capacity. Returns it
    /// empty only at the end, and only if the content was as it should be.
    pub async fn read(&mut self, mut buf: Vec<u8>) -> Result<Vec<u8>, S3Error> {
        buf.clear();
        while buf.len() < buf.capacity() && !self.done {
            let (from, room) = (buf.len(), buf.capacity() - buf.len());
            buf = match &mut self.aws {
                None => self.wire.read(self.session, buf, room).await?,
                Some(aws) => {
                    aws.read(&mut self.wire, self.session, buf, room, &mut self.trailers)
                        .await?
                }
            };
            let got = &buf[from..];
            self.received += got.len() as u64;
            if self.len.is_some_and(|len| self.received > len) {
                return Err(S3Error::INCOMPLETE_BODY);
            }
            if let Some((hash, _)) = &mut self.sha256 {
                hash.update(got);
            }
            if got.is_empty() {
                self.finish()?;
            }
        }
        Ok(buf)
    }

    fn finish(&mut self) -> Result<(), S3Error> {
        self.done = true;
        if self.len.is_some_and(|len| self.received != len) {
            return Err(S3Error::INCOMPLETE_BODY);
        }
        if let Some((hash, want)) = self.sha256.take()
            && hash.finish() != want
        {
            return Err(S3Error::CONTENT_SHA256_MISMATCH);
        }
        Ok(())
    }

    /// Reads a body that should be small, for requests made of XML.
    pub async fn read_all(&mut self, max: usize) -> Result<Vec<u8>, S3Error> {
        let mut all = Vec::new();
        let mut buf = Vec::with_capacity(DECODE_BUFFER);
        loop {
            buf = self.read(buf).await?;
            if buf.is_empty() {
                return Ok(all);
            }
            if all.len() + buf.len() > max {
                return Err(S3Error::BODY_TOO_LARGE);
            }
            all.extend_from_slice(&buf);
        }
    }

    /// Ends the use of the body, and tells what is left of it.
    pub fn into_rest(self) -> Wire {
        self.wire
    }
}

impl Wire {
    /// Appends up to `max` bytes, and none only at the end.
    async fn read(
        &mut self,
        session: &mut Session,
        mut out: Vec<u8>,
        max: usize,
    ) -> Result<Vec<u8>, S3Error> {
        if matches!(self.framing, Framing::End) {
            return Ok(out);
        }
        if std::mem::take(&mut self.wants_continue) && session.input.is_empty() {
            session.send_continue().await?;
        }
        let before = out.len();
        match &mut self.framing {
            Framing::End => {}
            Framing::Length(left) => {
                let max = max.min(usize::try_from(*left).unwrap_or(usize::MAX));
                out = session.take(out, max).await?;
                *left -= (out.len() - before) as u64;
                if *left == 0 {
                    self.framing = Framing::End;
                }
            }
            Framing::Chunked(decoder) => loop {
                let left = decoder.data_left();
                if left > 0 {
                    let max = max.min(usize::try_from(left).unwrap_or(usize::MAX));
                    out = session.take(out, max).await?;
                    decoder.skip_data((out.len() - before) as u64);
                    break;
                }
                let step = decoder.step(&session.input);
                let (used, event) = step.map_err(|_| S3Error::MALFORMED_HTTP)?;
                let (more, end) = match event {
                    ChunkEvent::NeedMore => (true, false),
                    ChunkEvent::End { .. } => (false, true),
                    _ => (false, false),
                };
                session.input.drain(..used);
                if end {
                    self.framing = Framing::End;
                    break;
                }
                if more {
                    session.receive().await?;
                }
            },
        }
        Ok(out)
    }

    /// Whether it is worth reading the rest to keep the connection.
    pub fn is_short(&self) -> bool {
        match self.framing {
            Framing::End => true,
            Framing::Length(left) => left <= SKIP_MAX && !self.wants_continue,
            Framing::Chunked(_) => false,
        }
    }

    pub async fn skip(mut self, session: &mut Session) -> Result<(), S3Error> {
        let mut buf = Vec::new();
        while !matches!(self.framing, Framing::End) {
            buf.clear();
            buf = self.read(session, buf, DECODE_BUFFER).await?;
        }
        Ok(())
    }
}

impl AwsChunks {
    /// Appends up to `max` bytes of content, and none only at the end.
    async fn read(
        &mut self,
        wire: &mut Wire,
        session: &mut Session,
        mut out: Vec<u8>,
        max: usize,
        trailers: &mut Vec<(String, String)>,
    ) -> Result<Vec<u8>, S3Error> {
        loop {
            let left = usize::try_from(self.decoder.data_left()).unwrap_or(usize::MAX);
            let buffered = self.input.len() - self.used;
            if left > 0 {
                let (before, max) = (out.len(), max.min(left));
                if buffered > 0 {
                    let n = buffered.min(max);
                    out.extend_from_slice(&self.input[self.used..][..n]);
                    self.used += n;
                } else {
                    // Straight to where it is wanted.
                    out = wire.read(session, out, max).await?;
                }
                let got = &out[before..];
                if got.is_empty() {
                    return Err(S3Error::INCOMPLETE_BODY);
                }
                self.decoder.skip_data(got.len() as u64);
                if let Some((hash, _)) = &mut self.chunk {
                    hash.update(got);
                }
                return Ok(out);
            }

            let step = self.decoder.step(&self.input[self.used..]);
            let (used, event) = step.map_err(|_| S3Error::INCOMPLETE_BODY)?;
            let mut more = false;
            match event {
                ChunkEvent::NeedMore => more = true,
                ChunkEvent::Data(_) => unreachable!("data is taken without the decoder"),
                ChunkEvent::Chunk { len, signature } => {
                    if let Some(verifier) = &mut self.verifier {
                        let signature = signature.ok_or(S3Error::SIGNATURE_MISMATCH)?;
                        let mut good = true;
                        if let Some((hash, signature)) = self.chunk.take() {
                            good = verifier.chunk(&hash.finish(), &signature);
                        }
                        if len > 0 {
                            self.chunk = Some((Sha256::new(), signature));
                        } else {
                            good = good && verifier.chunk(&EMPTY_SHA256, &signature);
                        }
                        if !good {
                            return Err(S3Error::SIGNATURE_MISMATCH);
                        }
                    }
                }
                ChunkEvent::End {
                    trailers: found,
                    signature,
                } => {
                    if let Some(verifier) = self.verifier.as_mut().filter(|_| self.signed_trailer) {
                        let mut canonical = String::new();
                        for (name, value) in &found {
                            canonical.extend([name, ":", value, "\n"]);
                        }
                        let signature = signature.ok_or(S3Error::SIGNATURE_MISMATCH)?;
                        if !verifier.trailer(canonical.as_bytes(), &signature) {
                            return Err(S3Error::SIGNATURE_MISMATCH);
                        }
                    } else if self.verifier.is_some() && !found.is_empty() {
                        // Nothing vouches for these.
                        return Err(S3Error::SIGNATURE_MISMATCH);
                    }
                    *trailers = found;
                    let extra = wire.read(session, Vec::new(), 1).await?;
                    if self.used + used != self.input.len() || !extra.is_empty() {
                        return Err(S3Error::INCOMPLETE_BODY);
                    }
                    return Ok(out);
                }
            }
            self.used += used;
            if more {
                self.input.drain(..self.used);
                self.used = 0;
                let before = self.input.len();
                let input = std::mem::take(&mut self.input);
                self.input = wire.read(session, input, DECODE_BUFFER).await?;
                if self.input.len() == before {
                    return Err(S3Error::INCOMPLETE_BODY);
                }
            }
        }
    }
}
