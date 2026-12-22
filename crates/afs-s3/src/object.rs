//! Requests to one object.

use std::cell::Cell;

use afs_store::{ETag, NewMeta, Object, ObjectMeta, Upload};

use crate::body::Body;
use crate::checksum::{self, Digests, Verified};
use crate::conditions::{self, Verdict, WriteConditions};
use crate::error::S3Error;
use crate::request::{Request, text};
use crate::xml::Xml;
use crate::{Content, ETagMode, Response, Worker};

/// This much is too much: 5 GiB are allowed.
const MAX_PUT: u64 = (5 << 30) + 1;
const MAX_USER_METADATA: usize = 2048;
pub(crate) const BUFFER: u64 = 256 * 1024;
/// Uploads with a buffer of their own at the same time, on one worker.
const MAX_UPLOADS: usize = 512;

/// What an object is asked about, besides its content.
const SUBRESOURCES: &[&str] = &[
    "acl",
    "attributes",
    "legal-hold",
    "renameObject",
    "restore",
    "retention",
    "select",
    "tagging",
    "torrent",
];

/// Requests with these ask for more than we can do. Doing the rest would
/// break a promise, such as encryption.
const UNSUPPORTED: &[&str] = &[
    "x-amz-copy-source-server-side-encryption-customer-algorithm",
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
        if req.method == "GET" && req.query("tagging").is_some() {
            let bucket = self.bucket(req)?;
            let found = self.store.head(&bucket, req.key.as_bytes()).await?;
            found.ok_or(S3Error::NO_SUCH_KEY)?;
            let mut xml = Xml::new("Tagging");
            xml.open("TagSet");
            xml.close("TagSet");
            return Ok(Response::xml(xml.finish()));
        }
        if req.query_names().any(|n| SUBRESOURCES.contains(&n))
            || req.query("versionId").is_some_and(|v| v != "null")
            || UNSUPPORTED.iter().any(|h| req.head.header(h).is_some())
        {
            return Err(S3Error::NOT_IMPLEMENTED);
        }
        if req.query("uploads").is_some() {
            return match req.method {
                "POST" => self.create_upload(req).await,
                _ => Err(S3Error::METHOD_NOT_ALLOWED),
            };
        }
        if req.query("uploadId").is_some() {
            return match req.method {
                "PUT" => self.put_part(req, body).await,
                "POST" => self.complete_upload(req, body).await,
                "DELETE" => self.abort_upload(req).await,
                "GET" => self.list_parts(req).await,
                _ => Err(S3Error::METHOD_NOT_ALLOWED),
            };
        }
        match req.method {
            // Not a whole object, so it must not become one.
            "PUT" if req.query("partNumber").is_some() => Err(S3Error::INVALID_ARGUMENT),
            "PUT" if req.header("x-amz-copy-source")?.is_some() => self.copy_object(req).await,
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
        let size = body_size(body)?;
        let headers = stored_headers(req)?;
        let conditions = WriteConditions::new(req)?;
        let digests = Digests::new(req, self.service.etag == ETagMode::Md5)?;
        let upload = self.store.upload(size).await?;
        let (upload, verified) = self
            .receive(Source::Body(body), size, digests, upload)
            .await?;
        let meta = NewMeta {
            modified_ms: req.now,
            etag: etag_of(size, &verified),
            checksum: Some(verified.checksum),
            headers,
            parts: Vec::new(),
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
        let response = Response::empty(200).with("etag", quoted(meta.etag));
        Ok(with_checksum(response, &meta))
    }

    /// Stores content, and checks it on the way.
    pub(crate) async fn receive(
        &self,
        mut source: Source<'_, '_>,
        size: u64,
        mut digests: Digests,
        mut upload: Upload,
    ) -> Result<(Upload, Verified), S3Error> {
        if self.uploads.get() >= MAX_UPLOADS {
            return Err(S3Error::SLOW_DOWN);
        }
        self.uploads.set(self.uploads.get() + 1);
        let _slot = UploadSlot(&self.uploads);
        let mut buf = Vec::with_capacity(size.clamp(1, BUFFER) as usize);
        loop {
            buf = match &mut source {
                Source::Body(body) => body.read(buf).await?,
                Source::Object { object, at, end } => {
                    let n = (*end - *at).min(BUFFER);
                    buf.clear();
                    let read = object.read(*at, n as usize, buf).await?;
                    *at += n;
                    read
                }
            };
            if buf.is_empty() {
                break;
            }
            buf = digests.update_with(&self.md5s, buf).await;
            buf = upload.write(buf).await?;
        }
        let verified = digests.finish(match &source {
            Source::Body(body) => Some(body),
            Source::Object { .. } => None,
        })?;
        Ok((upload, verified))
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
            .with("etag", quoted(meta.etag))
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

        let range = match (req.query("partNumber"), req.header("range")?) {
            (Some(_), Some(_)) => return Err(S3Error::RANGE_AND_PART),
            (Some(number), None) => {
                if !meta.parts.is_empty() {
                    response = response.with("x-amz-mp-parts-count", meta.parts.len().to_string());
                }
                Some(conditions::part(number, meta)?)
            }
            _ => conditions::range(req, meta).map_err(|e| S3Error {
                size: Some(meta.size),
                ..e
            })?,
        };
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
            // There is no way to write this range.
            Some((start, 0)) => (start, 0),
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

/// Where content comes from.
pub(crate) enum Source<'a, 'b> {
    Body(&'a mut Body<'b>),
    Object {
        object: &'a Object,
        at: u64,
        end: u64,
    },
}

pub(crate) fn body_size(body: &Body<'_>) -> Result<u64, S3Error> {
    match body.len().ok_or(S3Error::MISSING_CONTENT_LENGTH)? {
        MAX_PUT.. => Err(S3Error::BODY_TOO_LARGE),
        size => Ok(size),
    }
}

pub(crate) fn quoted(etag: ETag) -> String {
    format!("\"{etag}\"")
}

pub(crate) fn etag_of(size: u64, verified: &Verified) -> ETag {
    match verified.md5 {
        Some(hash) if verified.md5_is_etag => ETag { hash, parts: 0 },
        _ => fast_etag(size, &verified.checksum.value),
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
    let header = |c| Some((c, checksum::to_header(c)?));
    match meta.checksum.as_ref().and_then(header) {
        Some((c, (name, value))) => response
            .with(name, value)
            .with("x-amz-checksum-type", checksum::type_name(c)),
        None => response,
    }
}

/// Collects the headers to keep with an object.
pub(crate) fn stored_headers(req: &Request<'_>) -> Result<Vec<(String, String)>, S3Error> {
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
