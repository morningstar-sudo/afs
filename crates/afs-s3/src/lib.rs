//! The S3 protocol: routing, XML and error codes.
#![forbid(unsafe_code)]

mod conn;
mod error;
mod xml;

use std::cell::Cell;
use std::hash::{BuildHasher, RandomState};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use afs_auth::{Payload, Verifier};
use afs_hash::sha256;
use afs_http::Head;
use error::S3Error;

pub use conn::{Limits, serve_conn};

pub struct Response {
    pub status: u16,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

/// Answers S3 requests. Shared by all workers.
pub struct Service {
    verifier: Verifier,
}

impl Service {
    pub fn new(verifier: Verifier) -> Self {
        Service { verifier }
    }

    /// Answers one request. `now` is in seconds since 1970.
    pub fn handle(&self, head: &Head<'_>, body: &[u8], now: i64) -> Response {
        match self.route(head, body, now) {
            Ok(xml) => respond(200, &next_request_id(), xml, now),
            Err(e) => respond_error(e, head.path, now),
        }
    }

    fn route(&self, head: &Head<'_>, body: &[u8], now: i64) -> Result<Vec<u8>, S3Error> {
        let auth = self.verifier.verify(head, now)?;
        if let Payload::Sha256(want) = auth.payload
            && want != sha256(body)
        {
            return Err(S3Error::CONTENT_SHA256_MISMATCH);
        }
        match (head.method, head.path) {
            ("GET", "/") => Ok(xml::list_buckets()),
            (_, "/") => Err(S3Error::METHOD_NOT_ALLOWED),
            // No bucket can exist until there is storage.
            ("GET" | "HEAD" | "DELETE", _) => Err(S3Error::NO_SUCH_BUCKET),
            _ => Err(S3Error::NOT_IMPLEMENTED),
        }
    }
}

fn respond_error(e: S3Error, resource: &str, now: i64) -> Response {
    let id = next_request_id();
    respond(e.status, &id, e.to_xml(resource, &id), now)
}

fn respond(status: u16, id: &str, body: Vec<u8>, now: i64) -> Response {
    let now = UNIX_EPOCH + Duration::from_secs(now.max(0) as u64);
    Response {
        status,
        headers: vec![
            ("server", "AFS".into()),
            ("date", httpdate::fmt_http_date(now)),
            ("x-amz-request-id", id.into()),
            ("content-type", "application/xml".into()),
        ],
        body,
    }
}

/// Returns 16 hex digits, never the same twice in one process. Threads take
/// numbers in blocks, so that workers do not fight over one counter.
fn next_request_id() -> String {
    const BLOCK: u64 = 1 << 20;
    static SEED: LazyLock<u64> = LazyLock::new(|| RandomState::new().hash_one(0));
    static NEXT_BLOCK: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        static NEXT: Cell<u64> = const { Cell::new(0) };
    }
    let mut n = NEXT.get();
    if n.is_multiple_of(BLOCK) {
        n = NEXT_BLOCK.fetch_add(BLOCK, Ordering::Relaxed);
    }
    NEXT.set(n + 1);
    // Multiplying by an odd number keeps distinct numbers distinct.
    let id = n.wrapping_add(*SEED).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    format!("{id:016X}")
}
