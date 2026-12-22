//! The S3 protocol: routing, XML and error codes.
#![forbid(unsafe_code)]

mod body;
mod bucket;
mod checksum;
mod conditions;
mod conn;
mod copy;
mod error;
#[cfg(fuzzing)]
pub mod fuzz;
mod hashing;
mod list;
mod multipart;
mod object;
mod request;
mod xml;

use std::borrow::Cow;
use std::cell::Cell;
use std::hash::{BuildHasher, RandomState};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, UNIX_EPOCH};

use afs_auth::Verifier;
use afs_http::Head;
use afs_store::{Object, StoreWorker};
use body::Body;
use error::S3Error;
use hashing::Md5Queue;
use request::Request;

pub use conn::{Limits, serve_conn};

/// How ETags of new objects are made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ETagMode {
    /// The MD5 of the content, as in S3.
    Md5,
    /// From the size and a CRC-64. Much faster, and looks like the ETag of a
    /// multipart upload, so that clients do not take it for an MD5.
    Fast,
}

/// What all workers share.
pub struct Service {
    pub verifier: Verifier,
    pub region: String,
    pub etag: ETagMode,
    /// Also find the bucket in host names below this domain.
    pub domain: Option<String>,
}

/// Answers S3 requests on one thread.
pub struct Worker {
    service: Arc<Service>,
    store: Rc<StoreWorker>,
    uploads: Cell<usize>,
    md5s: Md5Queue,
}

pub(crate) struct Response {
    status: u16,
    headers: Vec<(Cow<'static, str>, String)>,
    content: Content,
}

#[expect(
    clippy::large_enum_variant,
    reason = "there is only one per connection"
)]
pub(crate) enum Content {
    Bytes(Vec<u8>),
    Object {
        object: Object,
        start: u64,
        len: u64,
    },
}

impl Content {
    fn len(&self) -> u64 {
        match self {
            Content::Bytes(b) => b.len() as u64,
            Content::Object { len, .. } => *len,
        }
    }
}

impl Response {
    fn empty(status: u16) -> Self {
        Response {
            status,
            headers: Vec::with_capacity(12),
            content: Content::Bytes(Vec::new()),
        }
    }

    fn xml(body: String) -> Self {
        let mut r = Response::empty(200).with("content-type", "application/xml");
        r.content = Content::Bytes(body.into_bytes());
        r
    }

    fn with(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

impl Worker {
    pub fn new(service: Arc<Service>, store: Rc<StoreWorker>) -> Self {
        Worker {
            service,
            store,
            uploads: Cell::new(0),
            md5s: Md5Queue::default(),
        }
    }

    pub(crate) async fn handle(&self, head: &Head<'_>, body: &mut Body<'_>, now: u64) -> Response {
        let secs = (now / 1000) as i64;
        let result = match self.service.verifier.verify(head, secs) {
            Ok(auth) => match body.expect(&auth, head) {
                Ok(()) => self.route(head, body, now).await,
                Err(e) => Err(e),
            },
            Err(e) => Err(e.into()),
        };
        match result {
            Ok(response) => finish(response, &next_request_id(), now),
            Err(e) => respond_error(e, head.path, now),
        }
    }

    async fn route(
        &self,
        head: &Head<'_>,
        body: &mut Body<'_>,
        now: u64,
    ) -> Result<Response, S3Error> {
        let req = Request::new(head, self.service.domain.as_deref(), now)?;
        if req.bucket.is_empty() {
            return match req.method {
                "GET" => Ok(self.list_buckets()),
                _ => Err(S3Error::METHOD_NOT_ALLOWED),
            };
        }
        if req.key.is_empty() {
            self.route_bucket(&req, body).await
        } else {
            self.route_object(&req, body).await
        }
    }
}

fn respond_error(e: S3Error, resource: &str, now: u64) -> Response {
    let id = next_request_id();
    let mut response = Response::empty(e.status).with("content-type", "application/xml");
    response.content = Content::Bytes(e.to_xml(resource, &id));
    if let Some(size) = e.size {
        response = response.with("content-range", format!("bytes */{size}"));
    }
    finish(response, &id, now)
}

/// Adds the headers that every response has.
fn finish(response: Response, id: &str, now: u64) -> Response {
    let date = UNIX_EPOCH + Duration::from_millis(now);
    response
        .with("server", "AFS")
        .with("date", httpdate::fmt_http_date(date))
        .with("x-amz-request-id", id)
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
