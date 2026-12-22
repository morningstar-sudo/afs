//! Multipart uploads.

use afs_hash::Md5;
use afs_store::{
    Checksum, ChecksumKind, ETag, Error, ListQuery, NewMeta, NewPart, ObjectMeta, PartMeta,
    UploadMeta,
};

use crate::body::Body;
use crate::checksum::{self, Digests, Verified};
use crate::conditions::{self, WriteConditions};
use crate::error::S3Error;
use crate::list::{Names, max_count};
use crate::object::{Source, body_size, etag_of, quoted, stored_headers};
use crate::request::Request;
use crate::xml::{self, Xml};
use crate::{ETagMode, Response, Worker};

const MAX_PARTS: u16 = 10_000;
/// All parts but the last have at least this size.
const MIN_PART: u64 = 5 << 20;
const MAX_XML: usize = 8 << 20;

/// A part as the client names it to complete an upload.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Wanted {
    number: u16,
    etag: String,
    /// Algorithm and value.
    checksums: Vec<(u8, String)>,
}

fn upload_id(req: &Request<'_>) -> Result<u64, S3Error> {
    let id = req.query("uploadId").filter(|id| id.len() == 16);
    let id = id.and_then(|id| u64::from_str_radix(id, 16).ok());
    id.ok_or(S3Error::NO_SUCH_UPLOAD)
}

fn show_id(id: u64) -> String {
    format!("{id:016x}")
}

/// What is kept with an upload that names no algorithm.
fn kind_of(upload: &UploadMeta) -> ChecksumKind {
    upload.checksum.unwrap_or(ChecksumKind {
        algorithm: checksum::DEFAULT,
        full_object: true,
    })
}

fn show_kind(kind: ChecksumKind) -> &'static str {
    match kind.full_object {
        true => "FULL_OBJECT",
        false => "COMPOSITE",
    }
}

fn checksum_kind(req: &Request<'_>) -> Result<Option<ChecksumKind>, S3Error> {
    let wanted = req.header("x-amz-checksum-type")?;
    let Some(name) = req.header("x-amz-checksum-algorithm")? else {
        return match wanted {
            None => Ok(None),
            Some(_) => Err(S3Error::INVALID_REQUEST_CHECKSUM),
        };
    };
    let algorithm = checksum::algorithm(name).ok_or(S3Error::INVALID_REQUEST_CHECKSUM)?;
    let full_object = match wanted {
        None => algorithm == checksum::DEFAULT,
        Some("FULL_OBJECT") if checksum::can_combine(algorithm) => true,
        Some("COMPOSITE") if algorithm != checksum::DEFAULT => false,
        Some(_) => return Err(S3Error::INVALID_REQUEST_CHECKSUM),
    };
    Ok(Some(ChecksumKind {
        algorithm,
        full_object,
    }))
}

impl Worker {
    pub(crate) async fn create_upload(&self, req: &Request<'_>) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let kind = checksum_kind(req)?;
        let meta = UploadMeta {
            created_ms: req.now,
            headers: stored_headers(req)?,
            checksum: kind,
        };
        let key = req.key.as_bytes();
        let id = self.store.create_upload(&bucket, key, meta).await?;
        let mut xml = Xml::new("InitiateMultipartUploadResult");
        xml.element("Bucket", &req.bucket);
        xml.element("Key", &req.key);
        xml.element("UploadId", &show_id(id));
        let mut response = Response::xml(xml.finish());
        if let Some(kind) = kind {
            response = response
                .with("x-amz-checksum-algorithm", checksum::name(kind.algorithm))
                .with("x-amz-checksum-type", show_kind(kind));
        }
        Ok(response)
    }

    pub(crate) async fn put_part(
        &self,
        req: &Request<'_>,
        body: &mut Body<'_>,
    ) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let (id, key) = (upload_id(req)?, req.key.as_bytes());
        let number = req.query("partNumber").and_then(|n| n.parse().ok());
        let number = number.filter(|n| (1..=MAX_PARTS).contains(n));
        let number = number.ok_or(S3Error::INVALID_PART_NUMBER_ARGUMENT)?;
        // Before the body is sent, if the client asks.
        let upload = self.store.find_upload(&bucket, key, id).await?;
        let algorithm = kind_of(&upload).algorithm;
        let need_md5 = self.service.etag == ETagMode::Md5;

        if req.header("x-amz-copy-source")?.is_some() {
            let object = self.copy_source(req).await?;
            let size = object.meta.size;
            let (start, len) = match req.header("x-amz-copy-source-range")? {
                None => (0, size),
                Some(range) => conditions::exact_range(range, size)?,
            };
            let same_checksum = object
                .meta
                .checksum
                .clone()
                .filter(|c| c.algorithm == algorithm && c.parts == 0);
            let (content, part) = match same_checksum {
                Some(checksum) if len == size && (object.meta.etag.parts == 0 || !need_md5) => {
                    let part = NewPart {
                        modified_ms: req.now,
                        etag: object.meta.etag,
                        checksum: Some(checksum),
                    };
                    (self.store.copy(&object).await?, part)
                }
                _ => {
                    let content = self.store.upload_part(len).await?;
                    let digests = Digests::of_copy(algorithm, need_md5);
                    let source = Source::Object {
                        object: &object,
                        at: start,
                        end: start + len,
                    };
                    let (content, verified) = self.receive(source, len, digests, content).await?;
                    (content, new_part(req.now, len, verified))
                }
            };
            drop(object);
            let done = part.clone();
            self.store
                .commit_part(&bucket, key, id, number, content, part)
                .await?;
            return Ok(copy_result("CopyPartResult", &done));
        }

        let size = body_size(body)?;
        let digests = Digests::of_part(req, need_md5, upload.checksum.map(|c| c.algorithm))?;
        let content = self.store.upload_part(size).await?;
        let (content, verified) = self
            .receive(Source::Body(body), size, digests, content)
            .await?;
        let part = new_part(req.now, size, verified);
        let mut response = Response::empty(200).with("etag", quoted(part.etag));
        if let Some((name, value)) = part.checksum.as_ref().and_then(checksum::to_header) {
            response = response.with(name, value);
        }
        self.store
            .commit_part(&bucket, key, id, number, content, part)
            .await?;
        Ok(response)
    }

    pub(crate) async fn complete_upload(
        &self,
        req: &Request<'_>,
        body: &mut Body<'_>,
    ) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let (id, key) = (upload_id(req), req.key.as_bytes());
        let conditions = WriteConditions::new(req)?;
        let xml = body.read_all(MAX_XML).await?;
        let wanted = parse_complete(&xml).ok_or(S3Error::MALFORMED_XML)?;
        if !wanted.is_sorted_by(|a, b| a.number < b.number) {
            return Err(S3Error::INVALID_PART_ORDER);
        }

        let decide = |upload: &UploadMeta, parts: &[(u16, PartMeta)]| {
            let chosen = choose(&wanted, parts)?;
            let kind = kind_of(upload);
            let checksum = checksum_of_parts(kind, &chosen);
            check_whole(req, kind, checksum.as_ref(), &chosen)?;
            let etags: Vec<ETag> = chosen.iter().map(|p| p.etag).collect();
            let new = NewMeta {
                modified_ms: req.now,
                etag: etag_of_parts(&etags),
                checksum,
                headers: upload.headers.clone(),
                parts: Vec::new(),
            };
            Ok::<_, Refused>((new, wanted.iter().map(|w| w.number).collect()))
        };
        let mut refused = S3Error::PRECONDITION_FAILED;
        let check =
            |old: Option<&ObjectMeta>| conditions.check(old).map_err(|e| refused = e).is_ok();
        let done = match id {
            Ok(id) => {
                let store = &self.store;
                store.complete_upload(&bucket, key, id, decide, check).await
            }
            Err(e) => Err(Refused::S3(e)),
        };
        let meta = match done {
            Ok(meta) => meta,
            Err(Refused::S3(S3Error::NO_SUCH_UPLOAD))
            | Err(Refused::Store(Error::NoSuchUpload)) => {
                // Perhaps it was completed, and the client missed the answer.
                let etags: Option<Vec<_>> = wanted.iter().map(|w| parse_etag(&w.etag)).collect();
                let etag = etags.map(|etags| etag_of_parts(&etags));
                let now = self.store.head(&bucket, key).await?;
                let same = now.filter(|now| Some(now.etag) == etag);
                same.ok_or(S3Error::NO_SUCH_UPLOAD)?
            }
            Err(Refused::Store(Error::ConditionFailed)) => return Err(refused),
            Err(Refused::Store(e)) => return Err(e.into()),
            Err(Refused::S3(e)) => return Err(e),
        };
        let mut xml = Xml::new("CompleteMultipartUploadResult");
        xml.element("Location", &format!("/{}/{}", req.bucket, req.key));
        xml.element("Bucket", &req.bucket);
        xml.element("Key", &req.key);
        xml.element("ETag", &quoted(meta.etag));
        xml.checksum(meta.checksum.as_ref(), true);
        Ok(Response::xml(xml.finish()))
    }

    pub(crate) async fn abort_upload(&self, req: &Request<'_>) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let id = upload_id(req)?;
        let key = req.key.as_bytes();
        self.store.abort_upload(&bucket, key, id).await?;
        Ok(Response::empty(204))
    }

    pub(crate) async fn list_parts(&self, req: &Request<'_>) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let id = upload_id(req)?;
        let key = req.key.as_bytes();
        let max = max_count(req, "max-parts")?;
        let after = match req.query("part-number-marker") {
            None | Some("") => 0,
            Some(n) => n.parse::<u32>().map_err(|_| S3Error::INVALID_ARGUMENT)?,
        };
        let upload = self.store.find_upload(&bucket, key, id).await?;
        let mut parts = self.store.parts(id).await?;
        parts.retain(|(n, _)| u32::from(*n) > after);
        let is_truncated = parts.len() > max;
        parts.truncate(max);

        let mut xml = Xml::new("ListPartsResult");
        xml.element("Bucket", &req.bucket);
        xml.element("Key", &req.key);
        xml.element("UploadId", &show_id(id));
        xml.owner("Initiator");
        xml.owner("Owner");
        xml.element("StorageClass", "STANDARD");
        xml.element("PartNumberMarker", &after.to_string());
        if let Some((last, _)) = parts.last() {
            xml.element("NextPartNumberMarker", &last.to_string());
        }
        xml.element("MaxParts", &max.to_string());
        xml.element("IsTruncated", if is_truncated { "true" } else { "false" });
        let kind = kind_of(&upload);
        xml.element("ChecksumAlgorithm", &checksum::name(kind.algorithm));
        xml.element("ChecksumType", show_kind(kind));
        for (number, part) in &parts {
            xml.open("Part");
            xml.element("PartNumber", &number.to_string());
            xml.time("LastModified", part.modified_ms);
            xml.element("ETag", &quoted(part.etag));
            xml.element("Size", &part.size.to_string());
            xml.checksum(part.checksum.as_ref(), false);
            xml.close("Part");
        }
        Ok(Response::xml(xml.finish()))
    }

    pub(crate) async fn list_uploads(&self, req: &Request<'_>) -> Result<Response, S3Error> {
        let bucket = self.bucket(req)?;
        let max = max_count(req, "max-uploads")?;
        let names = Names::new(req)?;
        let prefix = req.query("prefix").unwrap_or_default();
        let delimiter = req.query("delimiter").unwrap_or_default();
        let marker = req.query("key-marker").unwrap_or_default();
        let id_marker = req.query("upload-id-marker").filter(|id| !id.is_empty());
        let after = match (marker, id_marker) {
            ("", _) => None,
            (key, Some(id)) => {
                let id = u64::from_str_radix(id, 16).map_err(|_| S3Error::INVALID_ARGUMENT)?;
                Some([key.as_bytes(), &id.to_be_bytes()].concat())
            }
            // A common prefix, after which we go on as it is.
            (key, None)
                if !delimiter.is_empty()
                    && key.strip_prefix(prefix).is_some_and(|rest| {
                        rest.find(delimiter) == rest.len().checked_sub(delimiter.len())
                    }) =>
            {
                Some(key.as_bytes().to_vec())
            }
            // After all uploads of this key. No ID is ever as large.
            (key, None) => {
                let last = u64::MAX >> 8;
                Some([key.as_bytes(), &last.to_be_bytes()].concat())
            }
        };
        let query = ListQuery {
            prefix: prefix.into(),
            delimiter: delimiter.into(),
            after,
            max_keys: max,
        };
        let page = self.store.list_uploads(&bucket, query).await?;
        let split = |key: &[u8]| -> (String, String) {
            let (key, id) = key.split_last_chunk().unwrap_or((key, &[0; 8]));
            (names.show(key), show_id(u64::from_be_bytes(*id)))
        };

        let mut xml = Xml::new("ListMultipartUploadsResult");
        xml.element("Bucket", &bucket.name);
        xml.element("KeyMarker", &names.show(marker.as_bytes()));
        xml.element("UploadIdMarker", id_marker.unwrap_or_default());
        if let Some(next) = &page.next {
            if page.prefixes.last() == Some(next) {
                xml.element("NextKeyMarker", &names.show(next));
            } else {
                let (key, id) = split(next);
                xml.element("NextKeyMarker", &key);
                xml.element("NextUploadIdMarker", &id);
            }
        }
        xml.element("Prefix", &names.show(prefix.as_bytes()));
        if !delimiter.is_empty() {
            xml.element("Delimiter", &names.show(delimiter.as_bytes()));
        }
        names.describe(&mut xml);
        xml.element("MaxUploads", &max.to_string());
        let is_truncated = page.next.is_some();
        xml.element("IsTruncated", if is_truncated { "true" } else { "false" });
        for (key, upload) in &page.objects {
            let (key, id) = split(key);
            xml.open("Upload");
            xml.element("Key", &key);
            xml.element("UploadId", &id);
            xml.owner("Initiator");
            xml.owner("Owner");
            xml.element("StorageClass", "STANDARD");
            xml.time("Initiated", upload.created_ms);
            let kind = kind_of(upload);
            xml.element("ChecksumAlgorithm", &checksum::name(kind.algorithm));
            xml.element("ChecksumType", show_kind(kind));
            xml.close("Upload");
        }
        for prefix in &page.prefixes {
            xml.open("CommonPrefixes");
            xml.element("Prefix", &names.show(prefix));
            xml.close("CommonPrefixes");
        }
        Ok(Response::xml(xml.finish()))
    }
}

/// Why an upload is not completed.
enum Refused {
    Store(Error),
    S3(S3Error),
}

impl From<Error> for Refused {
    fn from(e: Error) -> Self {
        Refused::Store(e)
    }
}

impl From<S3Error> for Refused {
    fn from(e: S3Error) -> Self {
        Refused::S3(e)
    }
}

fn new_part(now: u64, size: u64, verified: Verified) -> NewPart {
    NewPart {
        modified_ms: now,
        etag: etag_of(size, &verified),
        checksum: Some(verified.checksum),
    }
}

pub(crate) fn copy_result(root: &'static str, copy: &NewPart) -> Response {
    let mut xml = Xml::new(root);
    xml.time("LastModified", copy.modified_ms);
    xml.element("ETag", &quoted(copy.etag));
    xml.checksum(copy.checksum.as_ref(), root == "CopyObjectResult");
    Response::xml(xml.finish())
}

/// Finds the parts that the client names, if they are what it thinks.
fn choose<'a>(
    wanted: &[Wanted],
    parts: &'a [(u16, PartMeta)],
) -> Result<Vec<&'a PartMeta>, S3Error> {
    let mut chosen = Vec::with_capacity(wanted.len());
    for want in wanted {
        let at = parts.binary_search_by_key(&want.number, |(n, _)| *n);
        let part = &parts[at.map_err(|_| S3Error::INVALID_PART)?].1;
        let same = |(algorithm, value): &(u8, String)| {
            let c = part.checksum.as_ref();
            c.filter(|c| c.algorithm == *algorithm)
                .is_none_or(|c| checksum::to_text(c) == *value)
        };
        if parse_etag(&want.etag) != Some(part.etag) || !want.checksums.iter().all(same) {
            return Err(S3Error::INVALID_PART);
        }
        chosen.push(part);
    }
    let not_last = chosen.split_last().map_or(&[][..], |(_, rest)| rest);
    if not_last.iter().any(|p| p.size < MIN_PART) {
        return Err(S3Error::ENTITY_TOO_SMALL);
    }
    Ok(chosen)
}

fn checksum_of_parts(kind: ChecksumKind, parts: &[&PartMeta]) -> Option<Checksum> {
    let parts: Option<Vec<(&Checksum, u64)>> = parts
        .iter()
        .map(|p| Some((p.checksum.as_ref()?, p.size)))
        .collect();
    checksum::of_parts(kind, &parts?)
}

/// Compares the object with what the client says it should be.
fn check_whole(
    req: &Request<'_>,
    kind: ChecksumKind,
    checksum: Option<&Checksum>,
    parts: &[&PartMeta],
) -> Result<(), S3Error> {
    if let Some(size) = req.header("x-amz-mp-object-size")? {
        let sum: u64 = parts.iter().map(|p| p.size).sum();
        if size.parse() != Ok(sum) {
            return Err(S3Error::INVALID_ARGUMENT);
        }
    }
    if req
        .header("x-amz-checksum-type")?
        .is_some_and(|t| t != show_kind(kind))
    {
        return Err(S3Error::INVALID_REQUEST_CHECKSUM);
    }
    if let Some((algorithm, value)) = checksum::announced(req)? {
        let same = checksum.filter(|c| c.algorithm == algorithm);
        let same = same.ok_or(S3Error::INVALID_REQUEST_CHECKSUM)?;
        if checksum::to_text(same) != value {
            return Err(S3Error::BAD_DIGEST);
        }
    }
    Ok(())
}

fn etag_of_parts(etags: &[ETag]) -> ETag {
    let mut md5 = Md5::new();
    for etag in etags {
        md5.update(&etag.hash);
    }
    ETag {
        hash: md5.finish(),
        parts: etags.len() as u32,
    }
}

fn parse_etag(text: &str) -> Option<ETag> {
    let text = text.trim().trim_matches('"');
    let (hash, parts) = match text.split_once('-') {
        Some((hash, parts)) => (hash, parts.parse().ok()?),
        None => (text, 0),
    };
    let hash = afs_hash::unhex(hash.as_bytes())?;
    Some(ETag { hash, parts })
}

pub(crate) fn parse_complete(text: &[u8]) -> Option<Vec<Wanted>> {
    let mut found = Vec::new();
    let mut part = Wanted::default();
    xml::read(text, "CompleteMultipartUpload", |path, text| {
        match path {
            ["Part", "PartNumber"] => part.number = text.trim().parse().ok()?,
            ["Part", "ETag"] => part.etag = text,
            ["Part", name] => {
                let algorithm = name.strip_prefix("Checksum").and_then(checksum::algorithm);
                part.checksums.extend(algorithm.map(|a| (a, text)));
            }
            ["Part"] => {
                let part = std::mem::take(&mut part);
                if part.number == 0 || part.etag.is_empty() {
                    return None;
                }
                found.push(part);
            }
            _ => {}
        }
        Some(())
    })?;
    (1..=usize::from(MAX_PARTS))
        .contains(&found.len())
        .then_some(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn etags() {
        let etag = ETag {
            hash: [0xab; 16],
            parts: 0,
        };
        let hex = "ab".repeat(16);
        assert_eq!(parse_etag(&format!("\"{hex}\"")), Some(etag));
        assert_eq!(parse_etag(&format!("{hex}-7")).unwrap().parts, 7);
        for bad in ["", "ab", "\"\"", &format!("{hex}-"), &format!("{hex}0")] {
            assert_eq!(parse_etag(bad), None, "{bad}");
        }
    }

    #[test]
    fn complete_xml() {
        let part = "<Part><ETag>&quot;e&quot;</ETag><PartNumber> 3 </PartNumber>\
                    <ChecksumCRC32>AAAAAA==</ChecksumCRC32><Other>1</Other></Part>";
        let whole = |parts: &str| {
            format!("<CompleteMultipartUpload xmlns=\"x\">{parts}</CompleteMultipartUpload>")
        };
        let parse = |parts: &str| parse_complete(whole(parts).as_bytes());
        let want = Wanted {
            number: 3,
            etag: "\"e\"".into(),
            checksums: vec![(0, "AAAAAA==".into())],
        };
        assert_eq!(parse(part), Some(vec![want]));
        for bad in [
            "",
            "<Part></Part>",
            "<Part><PartNumber>1</PartNumber></Part>",
            "<Part><ETag>e</ETag></Part>",
            "<Part><ETag>e</ETag><PartNumber>x</PartNumber></Part>",
            "<Part><ETag>e</ETag><PartNumber>70000</PartNumber></Part>",
            "<Part><ETag>e</ETag>",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
        assert_eq!(parse(&part.repeat(10_000)).unwrap().len(), 10_000);
        assert_eq!(parse(&part.repeat(10_001)), None);
    }
}
