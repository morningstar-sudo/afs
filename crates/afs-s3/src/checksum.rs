//! `Content-MD5` and the `x-amz-checksum-*` family.

use afs_hash::{Crc, CrcKind, Md5, Sha1, Sha256};
use afs_store::Checksum;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::body::Body;
use crate::error::S3Error;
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
/// What S3 uses when the client names none.
const DEFAULT: usize = 2;

enum Hasher {
    Crc(Crc),
    Sha1(Sha1),
    Sha256(Sha256),
}

/// Computes the hashes of a body, and compares them with what was announced.
pub(crate) struct Digests {
    md5: Option<Md5>,
    want_md5: Option<[u8; 16]>,
    algorithm: usize,
    hasher: Hasher,
    want: Want,
}

enum Want {
    Nothing,
    Value(Vec<u8>),
    InTrailer,
}

pub(crate) struct Verified {
    /// If it was needed.
    pub md5: Option<[u8; 16]>,
    pub checksum: Checksum,
}

/// The header for a stored checksum, and its value.
pub(crate) fn to_header(c: &Checksum) -> Option<(&'static str, String)> {
    let name = HEADERS.get(usize::from(c.algorithm))?;
    Some((name, STANDARD.encode(&c.value)))
}

/// The name of the algorithm as in listings, such as `CRC32C`.
pub(crate) fn algorithm_name(c: &Checksum) -> Option<String> {
    let name = HEADERS.get(usize::from(c.algorithm))?;
    Some(name.trim_start_matches("x-amz-checksum-").to_uppercase())
}

impl Digests {
    pub fn new(req: &Request<'_>, need_md5: bool) -> Result<Self, S3Error> {
        let want_md5 = match req.header("content-md5")? {
            None => None,
            Some(v) => {
                let bytes = STANDARD.decode(v).ok().and_then(|b| b.try_into().ok());
                Some(bytes.ok_or(S3Error::INVALID_DIGEST)?)
            }
        };
        let mut found = Vec::new();
        for (name, value) in req.head.headers() {
            if let Some(i) = HEADERS.iter().position(|h| h.eq_ignore_ascii_case(name)) {
                let value = STANDARD.decode(value).ok();
                let value = value.filter(|v| v.len() == digest_len(i));
                found.push((i, Want::Value(value.ok_or(S3Error::INVALID_DIGEST)?)));
            } else if name.eq_ignore_ascii_case("x-amz-trailer") {
                for name in text(value)?.split(',').map(str::trim) {
                    let i = HEADERS.iter().position(|h| h.eq_ignore_ascii_case(name));
                    found.push((i.ok_or(S3Error::INVALID_REQUEST_CHECKSUM)?, Want::InTrailer));
                }
            }
        }
        if found.len() > 1 {
            return Err(S3Error::INVALID_REQUEST_CHECKSUM);
        }
        let (algorithm, want) = found.pop().unwrap_or((DEFAULT, Want::Nothing));
        Ok(Digests {
            md5: (need_md5 || want_md5.is_some()).then(Md5::new),
            want_md5,
            algorithm,
            hasher: match algorithm {
                0 => Hasher::Crc(Crc::new(CrcKind::Crc32)),
                1 => Hasher::Crc(Crc::new(CrcKind::Crc32c)),
                2 => Hasher::Crc(Crc::new(CrcKind::Crc64Nvme)),
                3 => Hasher::Sha1(Sha1::new()),
                _ => Hasher::Sha256(Sha256::new()),
            },
            want,
        })
    }

    pub fn update(&mut self, data: &[u8]) {
        if let Some(md5) = &mut self.md5 {
            md5.update(data);
        }
        match &mut self.hasher {
            Hasher::Crc(h) => h.update(data),
            Hasher::Sha1(h) => h.update(data),
            Hasher::Sha256(h) => h.update(data),
        }
    }

    /// Call this once all of the body was read and passed to `update`.
    pub fn finish(self, body: &Body<'_>) -> Result<Verified, S3Error> {
        let md5 = self.md5.map(Md5::finish);
        let value = match self.hasher {
            Hasher::Crc(h) => h.finish(),
            Hasher::Sha1(h) => h.finish().to_vec(),
            Hasher::Sha256(h) => h.finish().to_vec(),
        };
        let want = match self.want {
            Want::Nothing => None,
            Want::Value(v) => Some(v),
            Want::InTrailer => {
                let sent = body.trailer(HEADERS[self.algorithm]);
                let sent = sent.ok_or(S3Error::INVALID_REQUEST_CHECKSUM)?;
                Some(STANDARD.decode(sent).map_err(|_| S3Error::INVALID_DIGEST)?)
            }
        };
        if want.is_some_and(|want| want != value)
            || (self.want_md5.is_some() && self.want_md5 != md5)
        {
            return Err(S3Error::BAD_DIGEST);
        }
        Ok(Verified {
            md5,
            checksum: Checksum {
                algorithm: self.algorithm as u8,
                value,
            },
        })
    }
}

fn digest_len(algorithm: usize) -> usize {
    [4, 4, 8, 20, 32][algorithm]
}
