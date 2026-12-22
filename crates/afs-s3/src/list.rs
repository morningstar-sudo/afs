//! ListObjects and ListObjectsV2.

use afs_hash::crc32c;
use afs_http::uri_encode;
use afs_store::ListQuery;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::checksum::algorithm_name;
use crate::error::S3Error;
use crate::request::Request;
use crate::xml::Xml;
use crate::{Response, Worker};

const MAX_KEYS: usize = 1000;

/// Says after which key to go on. The CRC finds tokens that were changed.
fn make_token(key: &[u8]) -> String {
    let mut bytes = crc32c(key).to_be_bytes().to_vec();
    bytes.extend_from_slice(key);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn read_token(token: &str) -> Option<Vec<u8>> {
    let bytes = URL_SAFE_NO_PAD.decode(token).ok()?;
    let (crc, key) = bytes.split_at_checked(4)?;
    (crc32c(key).to_be_bytes() == crc).then(|| key.to_vec())
}

impl Worker {
    pub(crate) async fn list_objects(&self, req: &Request<'_>) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let v2 = match req.query("list-type") {
            None => false,
            Some("2") => true,
            Some(_) => return Err(S3Error::INVALID_ARGUMENT),
        };
        let max_keys = match req.query("max-keys") {
            None | Some("") => MAX_KEYS,
            Some(n) => match n.parse::<u32>() {
                Ok(n) if n <= i32::MAX as u32 => MAX_KEYS.min(n as usize),
                _ => return Err(S3Error::INVALID_ARGUMENT),
            },
        };
        let url_encoded = match req.query("encoding-type") {
            None | Some("") => false,
            Some("url") => true,
            Some(_) => return Err(S3Error::INVALID_ARGUMENT),
        };
        let token = req.query("continuation-token").filter(|_| v2);
        let after_name = if v2 { "start-after" } else { "marker" };
        let after = match token {
            Some(token) => Some(read_token(token).ok_or(S3Error::INVALID_TOKEN)?),
            None => {
                let after = req.query(after_name).filter(|a| !a.is_empty());
                after.map(|a| a.as_bytes().to_vec())
            }
        };
        let prefix = req.query("prefix").unwrap_or_default();
        let delimiter = req.query("delimiter").unwrap_or_default();
        let query = ListQuery {
            prefix: prefix.into(),
            delimiter: delimiter.into(),
            after,
            max_keys,
        };
        let page = self.store.list(&bucket, query).await?;

        let encode = |name: &str| match url_encoded {
            false => name.to_owned(),
            true => {
                let mut out = String::with_capacity(name.len() + 16);
                uri_encode(name.as_bytes(), true, &mut out);
                out
            }
        };
        // Keys are checked to be text before they are stored.
        let key_text = |key: &[u8]| encode(&String::from_utf8_lossy(key));
        let mut xml = Xml::new("ListBucketResult");
        xml.element("Name", &bucket.name);
        xml.element("Prefix", &encode(prefix));
        if !delimiter.is_empty() {
            xml.element("Delimiter", &encode(delimiter));
        }
        xml.element("MaxKeys", &max_keys.to_string());
        if url_encoded {
            xml.element("EncodingType", "url");
        }
        xml.element(
            "IsTruncated",
            if page.next.is_some() { "true" } else { "false" },
        );
        if v2 {
            let count = page.objects.len() + page.prefixes.len();
            xml.element("KeyCount", &count.to_string());
            if let Some(token) = token {
                xml.element("ContinuationToken", token);
            }
            if let Some(after) = req.query("start-after") {
                xml.element("StartAfter", &encode(after));
            }
            if let Some(next) = &page.next {
                xml.element("NextContinuationToken", &make_token(next));
            }
        } else {
            xml.element("Marker", &encode(req.query("marker").unwrap_or_default()));
            if let Some(next) = &page.next {
                xml.element("NextMarker", &key_text(next));
            }
        }
        let with_owner = !v2 || req.query("fetch-owner") == Some("true");
        for (key, meta) in &page.objects {
            xml.open("Contents");
            xml.element("Key", &key_text(key));
            xml.time("LastModified", meta.modified_ms);
            xml.element("ETag", &format!("\"{}\"", meta.etag));
            if let Some(name) = meta.checksum.as_ref().and_then(algorithm_name) {
                xml.element("ChecksumAlgorithm", &name);
                xml.element("ChecksumType", "FULL_OBJECT");
            }
            xml.element("Size", &meta.size.to_string());
            if with_owner {
                xml.owner("Owner");
            }
            xml.element("StorageClass", "STANDARD");
            xml.close("Contents");
        }
        for prefix in &page.prefixes {
            xml.open("CommonPrefixes");
            xml.element("Prefix", &key_text(prefix));
            xml.close("CommonPrefixes");
        }
        Ok(Response::xml(xml.finish()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens() {
        let token = make_token("a/é".as_bytes());
        assert_eq!(read_token(&token).unwrap(), "a/é".as_bytes());
        for i in 0..token.len() {
            let mut bad = token.clone().into_bytes();
            bad[i] = if bad[i] == b'A' { b'B' } else { b'A' };
            assert_eq!(read_token(str::from_utf8(&bad).unwrap()), None, "{i}");
        }
        assert_eq!(read_token(""), None);
    }
}
