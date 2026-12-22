//! Requests to one object.

use std::cell::Cell;

use afs_store::{ETag, NewMeta, ObjectMeta};

use crate::body::Body;
use crate::checksum::{self, Digests, Verified};
use crate::conditions::{self, Verdict, WriteConditions};
use crate::error::S3Error;
use crate::request::{Request, text};
use crate::{Content, ETagMode, Response, Worker};

const MAX_PUT: u64 = 5 << 30;
const MAX_USER_METADATA: usize = 2048;
const BUFFER: u64 = 256 * 1024;
/// Uploads with a buffer of their own at the same time, on one worker.
const MAX_UPLOADS: usize = 512;

/// What an object is asked about, besides its content.
const SUBRESOURCES: &[&str] = &[
    "acl",
    "attributes",
    "legal-hold",
    "partNumber",
    "renameObject",
    "restore",
    "retention",
    "select",
    "tagging",
    "torrent",
    "uploadId",
    "uploads",
];

/// Requests with these ask for more than we can do. Doing the rest would
/// break a promise, such as encryption.
const UNSUPPORTED: &[&str] = &[
    "x-amz-copy-source",
    "x-amz-object-lock-legal-hold",
    "x-amz-object-lock-mode",
    "x-amz-object-lock-retain-until-date",
    "x-amz-server-side-encryption",
    "x-amz-server-side-encryption-customer-algorithm",
    "x-amz-tagging",
    "x-amz-write-offset-bytes",
];

const STORED_HEADERS: &[&str] = &[
    "cache-control",
    "content-disposition",
    "content-encoding",
    "content-language",
    "content-type",
    "expires",
];

struct UploadSlot<'a>(&'a Cell<usize>);

impl Drop for UploadSlot<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

impl Worker {
    pub(crate) async fn route_object(
        &self,
        req: &Request<'_>,
        body: &mut Body<'_>,
    ) -> Result<Response, S3Error> {
        if req.query_names().any(|n| SUBRESOURCES.contains(&n))
            || req.query("versionId").is_some_and(|v| v != "null")
            || UNSUPPORTED.iter().any(|h| req.head.header(h).is_some())
        {
            return Err(S3Error::NOT_IMPLEMENTED);
        }
        match req.method {
            "PUT" => self.put_object(req, body).await,
            "GET" | "HEAD" => self.get_object(req).await,
            "DELETE" => {
                let bucket = self.bucket(req)?;
                let conditions = WriteConditions::new(req)?;
                let mut refused = S3Error::PRECONDITION_FAILED;
                let check = |old: Option<&ObjectMeta>| {
                    conditions.check(old).map_err(|e| refused = e).is_ok()
                };
                let done = self.store.delete(&bucket, req.key.as_bytes(), check).await;
                match done {
                    Err(afs_store::Error::ConditionFailed) => Err(refused),
                    Err(e) => Err(e.into()),
                    Ok(_) => Ok(Response::empty(204)),
                }
            }
            "POST" => Err(S3Error::NOT_IMPLEMENTED),
            _ => Err(S3Error::METHOD_NOT_ALLOWED),
        }
    }

    async fn put_object(
        &self,
        req: &Request<'_>,
        body: &mut Body<'_>,
    ) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let size = body.len().ok_or(S3Error::MISSING_CONTENT_LENGTH)?;
        if size > MAX_PUT {
            return Err(S3Error::BODY_TOO_LARGE);
        }
        let headers = stored_headers(req)?;
        let conditions = WriteConditions::new(req)?;
        let mut digests = Digests::new(req, self.service.etag == ETagMode::Md5)?;

        if self.uploads.get() >= MAX_UPLOADS {
            return Err(S3Error::SLOW_DOWN);
        }
        self.uploads.set(self.uploads.get() + 1);
        let _slot = UploadSlot(&self.uploads);
        let mut upload = self.store.upload(size).await?;
        let mut buf = Vec::with_capacity(size.clamp(1, BUFFER) as usize);
        loop {
            buf = body.read(buf).await?;
            if buf.is_empty() {
                break;
            }
            digests.update(&buf);
            buf = upload.write(buf).await?;
        }
        drop(buf);
        let Verified { md5, checksum } = digests.finish(body)?;

        let meta = NewMeta {
            modified_ms: req.now,
            etag: match md5 {
                Some(hash) if self.service.etag == ETagMode::Md5 => ETag { hash, parts: 0 },
                _ => fast_etag(size, &checksum.value),
            },
            checksum: Some(checksum),
            headers,
        };
        let mut refused = S3Error::PRECONDITION_FAILED;
        let check =
            |old: Option<&ObjectMeta>| conditions.check(old).map_err(|e| refused = e).is_ok();
        let key = req.key.as_bytes();
        let done = self.store.commit(&bucket, key, upload, meta, check).await;
        let meta = match done {
            Err(afs_store::Error::ConditionFailed) => return Err(refused),
            done => done?,
        };
        let response = Response::empty(200).with("etag", format!("\"{}\"", meta.etag));
        Ok(with_checksum(response, &meta))
    }

    async fn get_object(&self, req: &Request<'_>) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let found = self.store.get(&bucket, req.key.as_bytes()).await?;
        let object = found.ok_or(S3Error::NO_SUCH_KEY)?;
        let meta = &object.meta;

        let verdict = conditions::check_read(req, meta)?;
        if verdict == Verdict::Failed {
            return Err(S3Error::PRECONDITION_FAILED);
        }
        let modified = httpdate::fmt_http_date(conditions::modified(meta));
        let mut response = Response::empty(200)
            .with("etag", format!("\"{}\"", meta.etag))
            .with("last-modified", modified);
        if verdict == Verdict::NotModified {
            response.status = 304;
            for (name, value) in &meta.headers {
                if matches!(name.as_str(), "cache-control" | "expires") {
                    response.headers.push((name.clone().into(), value.clone()));
                }
            }
            return Ok(response);
        }

        let range = conditions::range(req, meta)?;
        response = response.with("accept-ranges", "bytes");
        let overrides = response_overrides(req)?;
        for (name, value) in &meta.headers {
            if !overrides.iter().any(|(n, _)| n == name) {
                response.headers.push((name.clone().into(), value.clone()));
            }
        }
        for (name, value) in overrides {
            response = response.with(name, value);
        }
        let (start, len) = match range {
            None => {
                let mode = req.header("x-amz-checksum-mode")?.unwrap_or_default();
                if mode.eq_ignore_ascii_case("enabled") {
                    response = with_checksum(response, meta);
                }
                (0, meta.size)
            }
            Some((start, len)) => {
                response.status = 206;
                let range = format!("bytes {start}-{}/{}", start + len - 1, meta.size);
                response = response.with("content-range", range);
                (start, len)
            }
        };
        response.content = Content::Object { object, start, len };
        Ok(response)
    }
}

/// The last 16 bytes at most of a checksum, mixed with the size. Marked as
/// having one part, which keeps clients from comparing it with an MD5.
fn fast_etag(size: u64, checksum: &[u8]) -> ETag {
    let mut hash = [0; 16];
    hash[..8].copy_from_slice(&size.to_be_bytes());
    for (i, b) in checksum.iter().enumerate() {
        hash[15 - i % 16] ^= b;
    }
    ETag { hash, parts: 1 }
}

fn with_checksum(response: Response, meta: &ObjectMeta) -> Response {
    match meta.checksum.as_ref().and_then(checksum::to_header) {
        Some((name, value)) => response
            .with(name, value)
            .with("x-amz-checksum-type", "FULL_OBJECT"),
        None => response,
    }
}

/// Collects the headers to keep with an object.
fn stored_headers(req: &Request<'_>) -> Result<Vec<(String, String)>, S3Error> {
    let mut found: Vec<(String, String)> = Vec::new();
    let mut metadata = 0;
    for (name, value) in req.head.headers() {
        let name = name.to_ascii_lowercase();
        let is_metadata = name.starts_with("x-amz-meta-");
        if !is_metadata && !STORED_HEADERS.contains(&name.as_str()) {
            continue;
        }
        let mut value = text(value)?.to_owned();
        if is_metadata {
            metadata += name.len() - "x-amz-meta-".len() + value.len();
        }
        if name == "content-encoding" {
            // Describes the request and not the object.
            let kept = value.split(',').map(str::trim);
            let kept: Vec<_> = kept.filter(|e| *e != "aws-chunked").collect();
            value = kept.join(",");
            if value.is_empty() {
                continue;
            }
        }
        match found.iter_mut().find(|(n, _)| *n == name) {
            Some((_, old)) => {
                old.push(',');
                old.push_str(&value);
            }
            None => found.push((name, value)),
        }
    }
    if metadata > MAX_USER_METADATA {
        return Err(S3Error::METADATA_TOO_LARGE);
    }
    if !found.iter().any(|(n, _)| n == "content-type") {
        found.push(("content-type".into(), "binary/octet-stream".into()));
    }
    Ok(found)
}

/// Response headers set in the query, as presigned URLs for downloads do.
fn response_overrides(req: &Request<'_>) -> Result<Vec<(&'static str, String)>, S3Error> {
    let mut found = Vec::new();
    for name in STORED_HEADERS {
        if let Some(value) = req.query(&format!("response-{name}")) {
            // A line break would let the URL add headers of its own.
            if value.chars().any(char::is_control) {
                return Err(S3Error::INVALID_ARGUMENT);
            }
            found.push((*name, value.to_owned()));
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_etags_differ_with_size_and_content() {
        let etag = fast_etag(5, &[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(etag.to_string(), "00000000000000050807060504030201-1");
        assert_ne!(etag, fast_etag(6, &[1, 2, 3, 4, 5, 6, 7, 8]));
        assert_ne!(etag, fast_etag(5, &[1, 2, 3, 4, 5, 6, 7, 9]));
    }
}
