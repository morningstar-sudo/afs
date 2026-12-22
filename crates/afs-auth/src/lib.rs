//! AWS Signature Version 4 verification. Does no I/O and reads no clock.
#![forbid(unsafe_code)]

mod canonical;
mod chunk;
mod date;

use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};

use afs_hash::{ct_eq, unhex};
use afs_http::{Head, percent_decode, query_pairs};
use canonical::ALGORITHM;

pub use chunk::ChunkVerifier;

const MAX_SKEW_SECS: i64 = 15 * 60;
const MAX_EXPIRES_SECS: i64 = 7 * 24 * 3600;

/// How the client declared the request body in `x-amz-content-sha256`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Payload {
    Sha256([u8; 32]),
    Unsigned,
    StreamingSigned,
    StreamingSignedTrailer,
    StreamingUnsignedTrailer,
}

/// What a verified request proved, and what chunk signatures build on.
pub struct AuthContext {
    pub payload: Payload,
    pub signature: [u8; 32],
    pub signing_key: [u8; 32],
    pub amz_date: String,
    pub scope: String,
}

/// Leaves out the signing key and the signature.
impl std::fmt::Debug for AuthContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthContext")
            .field("payload", &self.payload)
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthError {
    Missing,
    UnsupportedV2,
    MalformedHeader,
    MalformedQuery,
    UnknownKey,
    Mismatch,
    Skewed,
    Expired,
    UnsignedHeader,
    BadContentSha256,
}

pub struct Verifier {
    access_key: String,
    secret_key: String,
    region: String,
    /// Tells this verifier's cached keys from those of another one.
    id: u64,
}

/// The signing key of the newest day seen. It changes once a day.
#[derive(Default)]
struct CachedKey {
    verifier: u64,
    day: String,
    key: [u8; 32],
}

thread_local! {
    /// One per thread: a shared cache would make every request on every core
    /// write to the same lock.
    static KEY_CACHE: RefCell<CachedKey> = RefCell::default();
}

/// The parts of a signature, wherever the client put them.
struct Claim<'a> {
    credential: Cow<'a, str>,
    signed: Cow<'a, str>,
    signature: [u8; 32],
    amz_date: Cow<'a, str>,
    malformed: AuthError,
}

impl Verifier {
    pub fn new(access_key: String, secret_key: String, region: String) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        Verifier {
            access_key,
            secret_key,
            region,
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Checks the signature of a request. `now` is in seconds since 1970.
    pub fn verify(&self, head: &Head<'_>, now: i64) -> Result<AuthContext, AuthError> {
        let presigned = query_pairs(head.query).any(|(name, _)| name == "X-Amz-Algorithm");
        let authorization = head.header("authorization");
        match authorization {
            Some(_) if presigned => Err(AuthError::MalformedQuery),
            Some(value) => self.verify_header(head, value, now),
            None if presigned => self.verify_presigned(head, now),
            None if query_pairs(head.query).any(|(name, _)| name == "AWSAccessKeyId") => {
                Err(AuthError::UnsupportedV2)
            }
            None => Err(AuthError::Missing),
        }
    }

    fn verify_header(
        &self,
        head: &Head<'_>,
        authorization: &[u8],
        now: i64,
    ) -> Result<AuthContext, AuthError> {
        let claim = header_claim(head, authorization)?;
        let signed_at = self.check_credential(&claim)?;
        if (now - signed_at).abs() > MAX_SKEW_SECS {
            return Err(AuthError::Skewed);
        }
        let payload = head
            .header("x-amz-content-sha256")
            .ok_or(AuthError::BadContentSha256)?;
        self.check_signature(head, claim, payload)
    }

    fn verify_presigned(&self, head: &Head<'_>, now: i64) -> Result<AuthContext, AuthError> {
        let (claim, expires) = query_claim(head)?;
        let signed_at = self.check_credential(&claim)?;
        if now < signed_at - MAX_SKEW_SECS {
            return Err(AuthError::Skewed);
        }
        if now > signed_at + expires {
            return Err(AuthError::Expired);
        }
        let payload = head
            .header("x-amz-content-sha256")
            .unwrap_or(b"UNSIGNED-PAYLOAD");
        self.check_signature(head, claim, payload)
    }

    /// Checks key, date and scope, and returns the time of signing.
    fn check_credential(&self, claim: &Claim<'_>) -> Result<i64, AuthError> {
        let signed_at = date::parse_amz_date(&claim.amz_date).ok_or(claim.malformed)?;
        // The access key comes first and could itself contain a slash.
        let mut parts = claim.credential.rsplitn(5, '/');
        let (Some(end), Some(service), Some(region), Some(day), Some(key)) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            return Err(claim.malformed);
        };
        if key != self.access_key {
            return Err(AuthError::UnknownKey);
        }
        if end != "aws4_request"
            || service != "s3"
            || region != self.region
            || day != &claim.amz_date[..8]
        {
            return Err(claim.malformed);
        }
        Ok(signed_at)
    }

    fn check_signature(
        &self,
        head: &Head<'_>,
        claim: Claim<'_>,
        payload: &[u8],
    ) -> Result<AuthContext, AuthError> {
        let is_signed = |name: &str| {
            claim
                .signed
                .split(';')
                .any(|s| s.eq_ignore_ascii_case(name))
        };
        let must_sign = |name: &str| {
            name.eq_ignore_ascii_case("host")
                || name
                    .get(..6)
                    .is_some_and(|p| p.eq_ignore_ascii_case("x-amz-"))
        };
        if head.headers().any(|(n, _)| must_sign(n) && !is_signed(n)) {
            return Err(AuthError::UnsignedHeader);
        }
        let kind = parse_payload(payload).ok_or(AuthError::BadContentSha256)?;

        let request =
            canonical::request_hash(head, &claim.signed, payload).ok_or(AuthError::Mismatch)?;
        let day = &claim.amz_date[..8];
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let signing_key = self.signing_key(day);
        let want = canonical::signature(&signing_key, &claim.amz_date, &scope, &request);
        if !ct_eq(&want, &claim.signature) {
            return Err(AuthError::Mismatch);
        }
        Ok(AuthContext {
            payload: kind,
            signature: want,
            signing_key,
            amz_date: claim.amz_date.into_owned(),
            scope,
        })
    }

    fn signing_key(&self, day: &str) -> [u8; 32] {
        KEY_CACHE.with_borrow_mut(|cache| {
            let ours = cache.verifier == self.id;
            if ours && cache.day == day {
                return cache.key;
            }
            let key = canonical::signing_key(&self.secret_key, day, &self.region);
            // Old presigned URLs must not push out the key of the current day.
            if !ours || *day > *cache.day {
                *cache = CachedKey {
                    verifier: self.id,
                    day: day.to_owned(),
                    key,
                };
            }
            key
        })
    }
}

fn header_claim<'a>(head: &'a Head<'_>, authorization: &'a [u8]) -> Result<Claim<'a>, AuthError> {
    let bad = AuthError::MalformedHeader;
    let text = str::from_utf8(authorization).map_err(|_| bad)?;
    let (scheme, fields) = text.split_once(' ').ok_or(bad)?;
    match scheme {
        ALGORITHM => {}
        "AWS" => return Err(AuthError::UnsupportedV2),
        _ => return Err(bad),
    }
    let (mut credential, mut signed, mut signature) = (None, None, None);
    for field in fields.split(',') {
        let (name, value) = field.trim().split_once('=').ok_or(bad)?;
        match name {
            "Credential" => credential = Some(value),
            "SignedHeaders" => signed = Some(value),
            "Signature" => signature = Some(value),
            _ => return Err(bad),
        }
    }
    let amz_date = head.header("x-amz-date").ok_or(bad)?;
    Ok(Claim {
        credential: credential.ok_or(bad)?.into(),
        signed: signed.ok_or(bad)?.into(),
        signature: signature.and_then(|s| unhex(s.as_bytes())).ok_or(bad)?,
        amz_date: str::from_utf8(amz_date).map_err(|_| bad)?.into(),
        malformed: bad,
    })
}

/// Reads a presigned URL, and returns its lifetime in seconds as well.
fn query_claim<'a>(head: &'a Head<'_>) -> Result<(Claim<'a>, i64), AuthError> {
    let bad = AuthError::MalformedQuery;
    let get = |name: &str| -> Result<String, AuthError> {
        let (_, value) = query_pairs(head.query)
            .find(|(n, _)| *n == name)
            .ok_or(bad)?;
        String::from_utf8(percent_decode(value).ok_or(bad)?).map_err(|_| bad)
    };
    if get("X-Amz-Algorithm")? != ALGORITHM {
        return Err(bad);
    }
    let expires = match get("X-Amz-Expires")?.parse() {
        Ok(n @ 1..=MAX_EXPIRES_SECS) => n,
        _ => return Err(bad),
    };
    let claim = Claim {
        credential: get("X-Amz-Credential")?.into(),
        signed: get("X-Amz-SignedHeaders")?.into(),
        signature: unhex(get("X-Amz-Signature")?.as_bytes()).ok_or(bad)?,
        amz_date: get("X-Amz-Date")?.into(),
        malformed: bad,
    };
    Ok((claim, expires))
}

fn parse_payload(value: &[u8]) -> Option<Payload> {
    Some(match value {
        b"UNSIGNED-PAYLOAD" => Payload::Unsigned,
        b"STREAMING-AWS4-HMAC-SHA256-PAYLOAD" => Payload::StreamingSigned,
        b"STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" => Payload::StreamingSignedTrailer,
        b"STREAMING-UNSIGNED-PAYLOAD-TRAILER" => Payload::StreamingUnsignedTrailer,
        _ => Payload::Sha256(unhex(value)?),
    })
}
