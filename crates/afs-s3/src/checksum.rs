//! `Content-MD5` and the `x-amz-checksum-*` family.

use afs_hash::{Crc, CrcKind, Md5, Sha1, Sha256, crc_combine};
use afs_store::{Checksum, ChecksumKind};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::body::Body;
use crate::error::S3Error;
use crate::hashing::Md5Queue;
use crate::request::{Request, text};

/// Header names. The place in this list is what the store keeps, so new ones
/// go to the end.
const HEADERS: [&str; 5] = [
    "x-amz-checksum-crc32",
    "x-amz-checksum-crc32c",
    "x-amz-checksum-crc64nvme",
    "x-amz-checksum-sha1",
    "x-amz-checksum-sha256",
];
/// CRC-64/NVME, which S3 uses when the client names none.
pub(crate) const DEFAULT: u8 = 2;

enum Hasher {
    Crc(Crc),
    Sha1(Sha1),
    Sha256(Sha256),
}

fn crc_kind(algorithm: u8) -> Option<CrcKind> {
    match algorithm {
        0 => Some(CrcKind::Crc32),
        1 => Some(CrcKind::Crc32c),
        2 => Some(CrcKind::Crc64Nvme),
        _ => None,
    }
}

impl Hasher {
    fn new(algorithm: u8) -> Self {
        match crc_kind(algorithm) {
            Some(kind) => Hasher::Crc(Crc::new(kind)),
            None if algorithm == 3 => Hasher::Sha1(Sha1::new()),
            None => Hasher::Sha256(Sha256::new()),
        }
    }

    fn update(&mut self, data: &[u8]) {
        match self {
            Hasher::Crc(h) => h.update(data),
            Hasher::Sha1(h) => h.update(data),
            Hasher::Sha256(h) => h.update(data),
        }
    }

    fn finish(self) -> Vec<u8> {
        match self {
            Hasher::Crc(h) => h.finish(),
            Hasher::Sha1(h) => h.finish().to_vec(),
            Hasher::Sha256(h) => h.finish().to_vec(),
        }
    }
}

/// Computes the hashes of a body, and compares them with what was announced.
pub(crate) struct Digests {
    md5: Option<Md5>,
    md5_is_etag: bool,
    want_md5: Option<[u8; 16]>,
    /// The checksum to keep.
    algorithm: u8,
    hasher: Hasher,
    /// What the client says, and its hasher if it is not the one above.
    want: Option<(u8, Want)>,
    other: Option<Hasher>,
}

enum Want {
    Value(Vec<u8>),
    InTrailer,
}

pub(crate) struct Verified {
    /// If it was needed.
    pub md5: Option<[u8; 16]>,
    /// And not only to compare it with what the client says.
    pub md5_is_etag: bool,
    pub checksum: Checksum,
}

/// Finds an algorithm by its name, such as `CRC32C`.
pub(crate) fn algorithm(name: &str) -> Option<u8> {
    HEADERS
        .iter()
        .position(|h| h["x-amz-checksum-".len()..].eq_ignore_ascii_case(name))
        .map(|i| i as u8)
}

/// The name of an algorithm as in listings, such as `CRC32C`.
pub(crate) fn name(algorithm: u8) -> String {
    let header = HEADERS.get(usize::from(algorithm));
    header.map_or(String::new(), |h| {
        h["x-amz-checksum-".len()..].to_uppercase()
    })
}

/// The value as clients see it.
pub(crate) fn to_text(c: &Checksum) -> String {
    let value = STANDARD.encode(&c.value);
    match c.parts {
        0 => value,
        n => format!("{value}-{n}"),
    }
}

/// The header for a stored checksum, and its value.
pub(crate) fn to_header(c: &Checksum) -> Option<(&'static str, String)> {
    let name = HEADERS.get(usize::from(c.algorithm))?;
    Some((name, to_text(c)))
}

pub(crate) fn type_name(c: &Checksum) -> &'static str {
    match c.parts {
        0 => "FULL_OBJECT",
        _ => "COMPOSITE",
    }
}

/// The checksum in the headers of a request, if there is one.
pub(crate) fn announced(req: &Request<'_>) -> Result<Option<(u8, String)>, S3Error> {
    for (i, name) in HEADERS.iter().enumerate() {
        if let Some(value) = req.header(name)? {
            return Ok(Some((i as u8, value.to_owned())));
        }
    }
    Ok(None)
}

/// Whether the checksum of a whole follows from those of its parts.
pub(crate) fn can_combine(algorithm: u8) -> bool {
    crc_kind(algorithm).is_some()
}

/// The checksum of an object made of parts, from the checksum and the size of
/// each. `None` if they are not all of the same kind.
pub(crate) fn of_parts(kind: ChecksumKind, parts: &[(&Checksum, u64)]) -> Option<Checksum> {
    let algorithm = kind.algorithm;
    if parts.iter().any(|(c, _)| c.algorithm != algorithm) {
        return None;
    }
    if !kind.full_object {
        let mut hasher = Hasher::new(algorithm);
        for (c, _) in parts {
            hasher.update(&c.value);
        }
        return Some(Checksum {
            algorithm,
            value: hasher.finish(),
            parts: parts.len() as u32,
        });
    }
    let mut whole = Hasher::new(algorithm).finish();
    for (c, size) in parts {
        whole = crc_combine(crc_kind(algorithm)?, &whole, &c.value, *size)?;
    }
    Some(Checksum {
        algorithm,
        value: whole,
        parts: 0,
    })
}

impl Digests {
    /// For an object, which keeps the checksum that the client chose.
    pub fn new(req: &Request<'_>, need_md5: bool) -> Result<Self, S3Error> {
        let want = wanted(req)?;
        let algorithm = want.as_ref().map_or(DEFAULT, |(a, _)| *a);
        Self::build(req, need_md5, algorithm, want)
    }

    /// For a part, given what the client chose for the whole upload.
    pub fn of_part(req: &Request<'_>, need_md5: bool, chosen: Option<u8>) -> Result<Self, S3Error> {
        let want = wanted(req)?;
        let same = |chosen| want.as_ref().is_none_or(|(a, _)| *a == chosen);
        if !chosen.is_none_or(same) {
            return Err(S3Error::INVALID_REQUEST_CHECKSUM);
        }
        Self::build(req, need_md5, chosen.unwrap_or(DEFAULT), want)
    }

    /// For content that comes from ourselves.
    pub fn of_copy(algorithm: u8, need_md5: bool) -> Self {
        Digests {
            md5: need_md5.then(Md5::new),
            md5_is_etag: need_md5,
            want_md5: None,
            algorithm,
            hasher: Hasher::new(algorithm),
            want: None,
            other: None,
        }
    }

    fn build(
        req: &Request<'_>,
        need_md5: bool,
        algorithm: u8,
        want: Option<(u8, Want)>,
    ) -> Result<Self, S3Error> {
        let want_md5 = match req.header("content-md5")? {
            None => None,
            Some(v) => {
                let bytes = STANDARD.decode(v).ok().and_then(|b| b.try_into().ok());
                Some(bytes.ok_or(S3Error::INVALID_DIGEST)?)
            }
        };
        let other = want.as_ref().filter(|(a, _)| *a != algorithm);
        Ok(Digests {
            want_md5,
            md5_is_etag: need_md5,
            other: other.map(|(a, _)| Hasher::new(*a)),
            want,
            ..Self::of_copy(algorithm, need_md5 || want_md5.is_some())
        })
    }

    pub fn update(&mut self, data: &[u8]) {
        if let Some(md5) = &mut self.md5 {
            md5.update(data);
        }
        if let Some(other) = &mut self.other {
            other.update(data);
        }
        self.hasher.update(data);
    }

    /// Like `update`, but computes the MD5 together with those of others.
    pub async fn update_with(&mut self, md5s: &Md5Queue, data: Vec<u8>) -> Vec<u8> {
        let md5 = self.md5.take();
        self.update(&data);
        let Some(md5) = md5 else {
            return data;
        };
        let (md5, data) = md5s.update(md5, data).await;
        self.md5 = Some(md5);
        data
    }

    /// Call this once all of the content was passed to `update`. The body is
    /// needed for its trailers.
    pub fn finish(self, body: Option<&Body<'_>>) -> Result<Verified, S3Error> {
        let md5 = self.md5.map(Md5::finish);
        let value = self.hasher.finish();
        if let Some((algorithm, want)) = self.want {
            let want = match want {
                Want::Value(v) => v,
                Want::InTrailer => {
                    let sent = body.and_then(|b| b.trailer(HEADERS[usize::from(algorithm)]));
                    let sent = sent.ok_or(S3Error::INVALID_REQUEST_CHECKSUM)?;
                    STANDARD.decode(sent).map_err(|_| S3Error::INVALID_DIGEST)?
                }
            };
            let found = self.other.map(Hasher::finish);
            if want != *found.as_ref().unwrap_or(&value) {
                return Err(S3Error::BAD_DIGEST);
            }
        }
        if self.want_md5.is_some() && self.want_md5 != md5 {
            return Err(S3Error::BAD_DIGEST);
        }
        Ok(Verified {
            md5,
            md5_is_etag: self.md5_is_etag,
            checksum: Checksum {
                algorithm: self.algorithm,
                value,
                parts: 0,
            },
        })
    }
}

/// The checksum that comes with a body.
fn wanted(req: &Request<'_>) -> Result<Option<(u8, Want)>, S3Error> {
    let find = |name: &str| HEADERS.iter().position(|h| h.eq_ignore_ascii_case(name));
    let mut found = Vec::new();
    for (name, value) in req.head.headers() {
        if let Some(i) = find(name) {
            let value = STANDARD.decode(value).ok();
            let value = value.filter(|v| v.len() == digest_len(i));
            found.push((i, Want::Value(value.ok_or(S3Error::INVALID_DIGEST)?)));
        } else if name.eq_ignore_ascii_case("x-amz-trailer") {
            for name in text(value)?.split(',').map(str::trim) {
                let i = find(name).ok_or(S3Error::INVALID_REQUEST_CHECKSUM)?;
                found.push((i, Want::InTrailer));
            }
        }
    }
    if found.len() > 1 {
        return Err(S3Error::INVALID_REQUEST_CHECKSUM);
    }
    Ok(found.pop().map(|(i, want)| (i as u8, want)))
}

fn digest_len(algorithm: usize) -> usize {
    [4, 4, 8, 20, 32][algorithm]
}
