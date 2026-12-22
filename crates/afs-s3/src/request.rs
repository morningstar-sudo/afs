use afs_http::{Head, percent_decode, query_pairs};

use crate::error::S3Error;

const MAX_KEY: usize = 1024;

/// A verified request, taken apart.
pub(crate) struct Request<'a> {
    pub head: &'a Head<'a>,
    pub method: &'a str,
    /// Empty for requests to the service itself.
    pub bucket: String,
    /// Empty for requests to a bucket.
    pub key: String,
    query: Vec<(String, String)>,
    /// In milliseconds since 1970.
    pub now: u64,
}

impl<'a> Request<'a> {
    pub fn new(head: &'a Head<'a>, domain: Option<&str>, now: u64) -> Result<Self, S3Error> {
        let path = head.path.strip_prefix('/').unwrap_or(head.path);
        let host = head.header("host").and_then(|h| str::from_utf8(h).ok());
        let by_host = domain
            .zip(host)
            .and_then(|(domain, host)| bucket_of_host(host, domain));
        // Split before decoding: an encoded slash is not a separator.
        let (bucket, key) = match &by_host {
            Some(bucket) => (bucket.as_str(), path),
            None => path.split_once('/').unwrap_or((path, "")),
        };
        let (bucket, key) = (decode(bucket)?, decode(key)?);
        if key.len() > MAX_KEY {
            return Err(S3Error::KEY_TOO_LONG);
        }
        let query = query_pairs(head.query)
            .map(|(name, value)| Ok((decode(name)?, decode(value)?)))
            .collect::<Result<_, S3Error>>()?;
        Ok(Request {
            head,
            method: head.method,
            bucket,
            key,
            query,
            now,
        })
    }

    pub fn query(&self, name: &str) -> Option<&str> {
        let found = self.query.iter().find(|(n, _)| n == name);
        found.map(|(_, value)| value.as_str())
    }

    pub fn query_names(&self) -> impl Iterator<Item = &str> {
        self.query.iter().map(|(name, _)| name.as_str())
    }

    /// A header as text. One that is not text counts as an error.
    pub fn header(&self, name: &str) -> Result<Option<&'a str>, S3Error> {
        self.head.header(name).map(text).transpose()
    }
}

pub(crate) fn text(value: &[u8]) -> Result<&str, S3Error> {
    str::from_utf8(value).map_err(|_| S3Error::INVALID_ARGUMENT)
}

pub(crate) fn decode(s: &str) -> Result<String, S3Error> {
    let bytes = percent_decode(s).ok_or(S3Error::INVALID_URI)?;
    String::from_utf8(bytes).map_err(|_| S3Error::INVALID_URI)
}

fn bucket_of_host(host: &str, domain: &str) -> Option<String> {
    let name = match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => host,
    };
    let name = name.to_ascii_lowercase();
    let bucket = name.strip_suffix(domain)?.strip_suffix('.')?;
    (!bucket.is_empty()).then(|| bucket.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_in_host_names() {
        for (host, bucket) in [
            ("photos.s3.test", Some("photos")),
            ("a.b.S3.test:9000", Some("a.b")),
            ("s3.test", None),
            ("s3.test:9000", None),
            ("xs3.test", None),
            ("localhost:9000", None),
            ("[::1]:9000", None),
        ] {
            let found = bucket_of_host(host, "s3.test");
            assert_eq!(found.as_deref(), bucket, "{host}");
        }
    }
}
