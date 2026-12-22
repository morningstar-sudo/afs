//! Requests to a bucket, except for listings.

use std::sync::Arc;

use afs_store::{Bucket, ObjectMeta};
use futures_util::future::join_all;
use quick_xml::events::Event;

use crate::body::Body;
use crate::checksum::Digests;
use crate::conditions;
use crate::error::S3Error;
use crate::request::Request;
use crate::xml::Xml;
use crate::{Response, Worker};

const MAX_CONFIG: usize = 64 * 1024;
/// Enough for 1000 of the longest keys, each byte written as an entity.
const MAX_DELETE: usize = 8 * 1024 * 1024;
const MAX_DELETE_KEYS: usize = 1000;

/// What a bucket is asked about, besides its content.
const SUBRESOURCES: &[&str] = &[
    "accelerate",
    "acl",
    "analytics",
    "cors",
    "delete",
    "encryption",
    "intelligent-tiering",
    "inventory",
    "lifecycle",
    "location",
    "logging",
    "metadataConfiguration",
    "metadataTable",
    "metrics",
    "notification",
    "object-lock",
    "ownershipControls",
    "policy",
    "policyStatus",
    "publicAccessBlock",
    "replication",
    "requestPayment",
    "session",
    "tagging",
    "uploads",
    "versioning",
    "versions",
    "website",
];

impl Worker {
    pub(crate) fn bucket(&self, req: &Request<'_>) -> Result<Arc<Bucket>, S3Error> {
        let bucket = self.store.bucket(&req.bucket);
        bucket.ok_or(S3Error::NO_SUCH_BUCKET)
    }

    pub(crate) async fn route_bucket(
        &self,
        req: &Request<'_>,
        body: &mut Body<'_>,
    ) -> Result<Response, S3Error> {
        let about = req.query_names().find(|n| SUBRESOURCES.contains(n));
        match (req.method, about) {
            ("PUT", None) => self.create_bucket(req, body).await,
            ("GET", None) => self.list_objects(req).await,
            ("HEAD", None) => {
                self.bucket(req)?;
                Ok(Response::empty(200).with("x-amz-bucket-region", &self.service.region))
            }
            ("DELETE", None) => {
                self.store.delete_bucket(&req.bucket).await?;
                Ok(Response::empty(204))
            }
            ("POST", Some("delete")) => self.delete_objects(req, body).await,
            ("GET", Some(about)) => {
                self.bucket(req)?;
                self.describe(about)
            }
            ("PUT" | "POST" | "DELETE", _) => Err(S3Error::NOT_IMPLEMENTED),
            _ => Err(S3Error::METHOD_NOT_ALLOWED),
        }
    }

    /// Answers for a bucket that has nothing configured, as none can.
    fn describe(&self, about: &str) -> Result<Response, S3Error> {
        Err(match about {
            "location" => {
                let mut xml = Xml::new("LocationConstraint");
                if self.service.region != "us-east-1" {
                    xml.text(&self.service.region);
                }
                return Ok(Response::xml(xml.finish()));
            }
            "versioning" => {
                return Ok(Response::xml(Xml::new("VersioningConfiguration").finish()));
            }
            "policy" | "policyStatus" => S3Error::NO_POLICY,
            "lifecycle" => S3Error::NO_LIFECYCLE,
            "cors" => S3Error::NO_CORS,
            "tagging" => S3Error::NO_TAGS,
            "encryption" => S3Error::NO_ENCRYPTION,
            "website" => S3Error::NO_WEBSITE,
            "publicAccessBlock" => S3Error::NO_ACCESS_BLOCK,
            "object-lock" => S3Error::NO_OBJECT_LOCK,
            "replication" => S3Error::NO_REPLICATION,
            "ownershipControls" => S3Error::NO_OWNERSHIP,
            _ => S3Error::NOT_IMPLEMENTED,
        })
    }

    async fn create_bucket(
        &self,
        req: &Request<'_>,
        body: &mut Body<'_>,
    ) -> Result<Response, S3Error> {
        if req
            .header("x-amz-bucket-object-lock-enabled")?
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        {
            return Err(S3Error::NOT_IMPLEMENTED);
        }
        // It may name a region. There is only one here, so any will do.
        body.read_all(MAX_CONFIG).await?;
        if !is_bucket_name(&req.bucket) {
            return Err(S3Error::INVALID_BUCKET_NAME);
        }
        self.store.create_bucket(&req.bucket, req.now).await?;
        Ok(Response::empty(200).with("location", format!("/{}", req.bucket)))
    }

    async fn delete_objects(
        &self,
        req: &Request<'_>,
        body: &mut Body<'_>,
    ) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let mut digests = Digests::new(req, false)?;
        let xml = body.read_all(MAX_DELETE).await?;
        digests.update(&xml);
        digests.finish(body)?;
        let Deletion { targets, quiet } = parse_delete(&xml).ok_or(S3Error::MALFORMED_XML)?;

        // All at once, so that they share the syncs of the log.
        let results = join_all(targets.iter().map(async |target| {
            let Target {
                key,
                etag,
                version,
                has_more,
            } = target;
            if key.is_empty() || key.len() > 1024 {
                return Err(S3Error::KEY_TOO_LONG);
            }
            if version.as_ref().is_some_and(|v| v != "null") {
                return Err(S3Error::NO_SUCH_VERSION);
            }
            if *has_more {
                return Err(S3Error::NOT_IMPLEMENTED);
            }
            let check = |old: Option<&ObjectMeta>| match (etag, old) {
                (Some(etag), Some(old)) => conditions::matches(etag, &old.etag.to_string()),
                _ => true,
            };
            let done = self.store.delete(&bucket, key.as_bytes(), check).await;
            done.map_err(S3Error::from)
        }))
        .await;
        let mut out = Xml::new("DeleteResult");
        for (Target { key, .. }, result) in targets.iter().zip(results) {
            match result {
                Ok(_) if quiet => {}
                Ok(_) => {
                    out.open("Deleted");
                    out.element("Key", key);
                    out.close("Deleted");
                }
                Err(e) => {
                    out.open("Error");
                    out.element("Key", key);
                    out.element("Code", e.code);
                    out.element("Message", e.message);
                    out.close("Error");
                }
            }
        }
        Ok(Response::xml(out.finish()))
    }

    pub(crate) fn list_buckets(&self) -> Response {
        let mut xml = Xml::new("ListAllMyBucketsResult");
        xml.owner("Owner");
        xml.open("Buckets");
        for bucket in self.store.buckets() {
            xml.open("Bucket");
            xml.element("Name", &bucket.name);
            xml.time("CreationDate", bucket.created_ms);
            xml.close("Bucket");
        }
        xml.close("Buckets");
        Response::xml(xml.finish())
    }
}

/// The naming rules of S3 that are about form.
fn is_bucket_name(name: &str) -> bool {
    let is_alphanumeric = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let bytes = name.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes
            .iter()
            .all(|b| is_alphanumeric(b) || matches!(b, b'-' | b'.'))
        && bytes.first().is_some_and(is_alphanumeric)
        && bytes.last().is_some_and(is_alphanumeric)
        && !name.contains("..")
        && name.parse::<std::net::Ipv4Addr>().is_err()
}

#[derive(Debug, Default, PartialEq)]
struct Target {
    key: String,
    /// Delete only this content.
    etag: Option<String>,
    version: Option<String>,
    /// There were conditions we do not know.
    has_more: bool,
}

#[derive(Debug, PartialEq)]
struct Deletion {
    targets: Vec<Target>,
    quiet: bool,
}

fn parse_delete(xml: &[u8]) -> Option<Deletion> {
    let mut reader = quick_xml::Reader::from_str(str::from_utf8(xml).ok()?);
    let mut found = Deletion {
        targets: Vec::new(),
        quiet: false,
    };
    let mut path: Vec<String> = Vec::new();
    let mut text = String::new();
    let mut target = Target::default();
    let mut has_key = false;
    loop {
        match reader.read_event().ok()? {
            Event::Start(tag) => {
                path.push(tag.local_name().as_ref().to_owned());
                text.clear();
                if path.len() == 1 && path[0] != "Delete" {
                    return None;
                }
            }
            Event::Empty(tag) if path.is_empty() || tag.local_name().as_ref() == "Key" => {
                return None;
            }
            Event::Text(t) => text.push_str(&t),
            Event::CData(t) => text.push_str(&t),
            Event::GeneralRef(r) => match r.resolve_char_ref().ok()? {
                Some(c) => text.push(c),
                None => text.push_str(quick_xml::escape::resolve_predefined_entity(&r)?),
            },
            Event::End(_) => {
                let names: Vec<&str> = path.iter().map(String::as_str).collect();
                match names[..] {
                    [_, "Object", "Key"] => {
                        target.key = std::mem::take(&mut text);
                        has_key = true;
                    }
                    [_, "Object", "ETag"] => target.etag = Some(std::mem::take(&mut text)),
                    [_, "Object", "VersionId"] => {
                        target.version = Some(std::mem::take(&mut text));
                    }
                    [_, "Object", _] => target.has_more = true,
                    [_, "Object"] if std::mem::take(&mut has_key) => {
                        found.targets.push(std::mem::take(&mut target));
                    }
                    [_, "Object"] => return None,
                    [_, "Quiet"] => found.quiet = text.trim() == "true",
                    _ => {}
                }
                path.pop();
                text.clear();
            }
            Event::Eof => break,
            Event::DocType(_) => return None,
            _ => {}
        }
    }
    let count = found.targets.len();
    (path.is_empty() && (1..=MAX_DELETE_KEYS).contains(&count)).then_some(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_names() {
        for good in ["abc", "a-b.c1", "1ab", &"a".repeat(63)] {
            assert!(is_bucket_name(good), "{good}");
        }
        let long = "a".repeat(64);
        for bad in [
            "ab", "Abc", "a_b", "-ab", "ab-", "a..b", ".ab", "1.2.3.4", "é23", &long,
        ] {
            assert!(!is_bucket_name(bad), "{bad}");
        }
    }

    #[test]
    fn delete_xml() {
        let xml = "<?xml version=\"1.0\"?><Delete xmlns=\"x\">\n <Object><Key> a&lt;&#x1;&amp;é\
                   </Key><VersionId/><ETag>&quot;e&quot;</ETag></Object><Object><Key><![CDATA[<b>]]></Key></Object>\
                   <Quiet>true</Quiet></Delete>";
        assert_eq!(
            parse_delete(xml.as_bytes()),
            Some(Deletion {
                targets: vec![
                    Target {
                        key: " a<\u{1}&é".into(),
                        etag: Some("\"e\"".into()),
                        ..Target::default()
                    },
                    Target {
                        key: "<b>".into(),
                        ..Target::default()
                    },
                ],
                quiet: true
            })
        );
        for bad in [
            "",
            "x",
            "<Delete/>",
            "<Delete></Delete>",
            "<Delete><Object></Object></Delete>",
            "<Delete><Object><Key>a</Key></Object>",
            "<Delete><Object><Key>a</Kee></Object></Delete>",
            "<Delete><Object><Key>&nope;</Key></Object></Delete>",
            "<Other><Object><Key>a</Key></Object></Other>",
        ] {
            assert_eq!(parse_delete(bad.as_bytes()), None, "{bad}");
        }
        let many = "<Object><Key>a</Key></Object>".repeat(1001);
        assert_eq!(
            parse_delete(format!("<Delete>{many}</Delete>").as_bytes()),
            None
        );
    }
}
