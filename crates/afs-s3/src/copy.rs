//! Copies of objects within the server.

use afs_store::{NewMeta, NewPart, Object, ObjectMeta};

use crate::checksum::{self, Digests};
use crate::conditions::{self, Verdict, WriteConditions};
use crate::error::S3Error;
use crate::multipart::copy_result;
use crate::object::{BUFFER, stored_headers};
use crate::request::{Request, decode};
use crate::{Response, Worker};

/// Bucket and key in `x-amz-copy-source`.
fn parse_source(source: &str) -> Result<(String, String), S3Error> {
    let (path, version) = match source.split_once("?versionId=") {
        Some((path, version)) => (path, version),
        None => (source, "null"),
    };
    let path = path.strip_prefix('/').unwrap_or(path);
    // Some clients encode this slash, too.
    let whole = decode(path)?;
    let (bucket, key) = match path.split_once('/') {
        Some((bucket, key)) => (decode(bucket)?, decode(key)?),
        None => {
            let split = whole.split_once('/');
            let (bucket, key) = split.ok_or(S3Error::INVALID_COPY_SOURCE)?;
            (bucket.to_owned(), key.to_owned())
        }
    };
    if bucket.is_empty() || key.is_empty() {
        return Err(S3Error::INVALID_COPY_SOURCE);
    }
    if version != "null" {
        return Err(S3Error::NO_SUCH_VERSION);
    }
    Ok((bucket, key))
}

impl Worker {
    /// Opens the object to copy, if its conditions are met.
    pub(crate) async fn copy_source(&self, req: &Request<'_>) -> Result<Object, S3Error> {
        let source = req.header("x-amz-copy-source")?.unwrap_or_default();
        let (bucket, key) = parse_source(source)?;
        let bucket = self.store.bucket(&bucket).ok_or(S3Error::NO_SUCH_BUCKET)?;
        let object = self.store.get_source(&bucket, key.as_bytes()).await?;
        let object = object.ok_or(S3Error::NO_SUCH_KEY)?;
        match conditions::check_source(req, &object.meta)? {
            Verdict::Proceed => Ok(object),
            _ => Err(S3Error::PRECONDITION_FAILED),
        }
    }

    pub(crate) async fn copy_object(&self, req: &Request<'_>) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let conditions = WriteConditions::new(req)?;
        let object = self.copy_source(req).await?;
        let replace = match req.header("x-amz-metadata-directive")? {
            None | Some("COPY") => false,
            Some("REPLACE") => true,
            Some(_) => return Err(S3Error::INVALID_ARGUMENT),
        };
        let source = parse_source(req.header("x-amz-copy-source")?.unwrap_or_default())?;
        if !replace && source == (req.bucket.clone(), req.key.clone()) {
            return Err(S3Error::COPY_TO_ITSELF);
        }
        let headers = match replace {
            true => stored_headers(req)?,
            false => object.meta.headers.clone(),
        };
        let mut checksum = object.meta.checksum.clone();
        if let Some(name) = req.header("x-amz-checksum-algorithm")? {
            let wanted = checksum::algorithm(name).ok_or(S3Error::INVALID_REQUEST_CHECKSUM)?;
            let has_it = |c: &afs_store::Checksum| c.algorithm == wanted && c.parts == 0;
            if !checksum.as_ref().is_some_and(has_it) {
                let mut digests = Digests::of_copy(wanted, false);
                let (mut at, mut buf) = (0, Vec::new());
                while at < object.meta.size {
                    let n = (object.meta.size - at).min(BUFFER);
                    buf.clear();
                    buf = object.read(at, n as usize, buf).await?;
                    digests.update(&buf);
                    at += n;
                }
                checksum = Some(digests.finish(None)?.checksum);
            }
        }
        let content = self.store.copy(&object).await?;
        let meta = NewMeta {
            modified_ms: req.now,
            etag: object.meta.etag,
            checksum,
            headers,
            parts: object.meta.parts.clone(),
        };
        drop(object);
        let mut refused = S3Error::PRECONDITION_FAILED;
        let check =
            |old: Option<&ObjectMeta>| conditions.check(old).map_err(|e| refused = e).is_ok();
        let key = req.key.as_bytes();
        match self.store.commit(&bucket, key, content, meta, check).await {
            Err(afs_store::Error::ConditionFailed) => Err(refused),
            Err(e) => Err(e.into()),
            Ok(meta) => Ok(copy_result(
                "CopyObjectResult",
                &NewPart {
                    modified_ms: meta.modified_ms,
                    etag: meta.etag,
                    checksum: meta.checksum,
                },
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sources() {
        let ok = |b: &str, k: &str| Ok((b.to_owned(), k.to_owned()));
        for (source, want) in [
            ("b/k", ok("b", "k")),
            ("/b/a/k%20%2B+", ok("b", "a/k ++")),
            ("b%2Fa%2Fk", ok("b", "a/k")),
            ("b/k?versionId=null", ok("b", "k")),
            ("b/k?versionId=1", Err(S3Error::NO_SUCH_VERSION)),
            ("b/k%3FversionId=1", ok("b", "k?versionId=1")),
            ("b", Err(S3Error::INVALID_COPY_SOURCE)),
            ("b/", Err(S3Error::INVALID_COPY_SOURCE)),
            ("/", Err(S3Error::INVALID_COPY_SOURCE)),
        ] {
            assert_eq!(parse_source(source), want, "{source}");
        }
    }
}
