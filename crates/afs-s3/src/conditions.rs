//! `If-Match` and its relatives, by RFC 9110, and `Range`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use afs_store::ObjectMeta;

use crate::error::S3Error;
use crate::request::Request;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    Proceed,
    NotModified,
    Failed,
}

/// HTTP dates have no fractions, so neither may what we compare them with.
pub(crate) fn modified(meta: &ObjectMeta) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(meta.modified_ms / 1000)
}

/// Whether a list like `"a", W/"b"` or `*` contains the ETag.
pub(crate) fn matches(list: &str, etag: &str) -> bool {
    list.split(',').map(str::trim).any(|t| {
        let t = t.strip_prefix("W/").unwrap_or(t);
        t == "*" || t.trim_matches('"') == etag
    })
}

/// Decides about a GET or HEAD.
pub(crate) fn check_read(req: &Request<'_>, meta: &ObjectMeta) -> Result<Verdict, S3Error> {
    let names = [
        "if-match",
        "if-unmodified-since",
        "if-none-match",
        "if-modified-since",
    ];
    check(req, meta, names)
}

/// Decides about the source of a copy.
pub(crate) fn check_source(req: &Request<'_>, meta: &ObjectMeta) -> Result<Verdict, S3Error> {
    let names = [
        "x-amz-copy-source-if-match",
        "x-amz-copy-source-if-unmodified-since",
        "x-amz-copy-source-if-none-match",
        "x-amz-copy-source-if-modified-since",
    ];
    check(req, meta, names)
}

fn check(req: &Request<'_>, meta: &ObjectMeta, names: [&str; 4]) -> Result<Verdict, S3Error> {
    let [matching, unmodified, none_matching, modified_since] = names;
    let etag = meta.etag.to_string();
    // A date that cannot be read is ignored, as the RFC says.
    let date = |name| -> Result<_, S3Error> {
        Ok(req
            .header(name)?
            .and_then(|v| httpdate::parse_http_date(v).ok()))
    };
    if let Some(list) = req.header(matching)? {
        if !matches(list, &etag) {
            return Ok(Verdict::Failed);
        }
    } else if date(unmodified)?.is_some_and(|t| modified(meta) > t) {
        return Ok(Verdict::Failed);
    }
    if let Some(list) = req.header(none_matching)? {
        if matches(list, &etag) {
            return Ok(Verdict::NotModified);
        }
    } else if date(modified_since)?.is_some_and(|t| modified(meta) <= t) {
        return Ok(Verdict::NotModified);
    }
    Ok(Verdict::Proceed)
}

/// Decides about a write, given what it would replace.
pub(crate) struct WriteConditions<'a> {
    if_match: Option<&'a str>,
    if_none_match: Option<&'a str>,
}

impl<'a> WriteConditions<'a> {
    pub fn new(req: &Request<'a>) -> Result<Self, S3Error> {
        Ok(WriteConditions {
            if_match: req.header("if-match")?,
            if_none_match: req.header("if-none-match")?,
        })
    }

    pub fn check(&self, old: Option<&ObjectMeta>) -> Result<(), S3Error> {
        let etag = old.map(|m| m.etag.to_string());
        if let Some(list) = self.if_match {
            let etag = etag.as_ref().ok_or(S3Error::NO_SUCH_KEY)?;
            if !matches(list, etag) {
                return Err(S3Error::PRECONDITION_FAILED);
            }
        }
        match (self.if_none_match, etag) {
            (Some(list), Some(etag)) if matches(list, &etag) => Err(S3Error::PRECONDITION_FAILED),
            _ => Ok(()),
        }
    }
}

/// The part of an object that is asked for, as start and length. `None` for
/// all of it, also when `Range` has a form that S3 ignores.
pub(crate) fn range(req: &Request<'_>, meta: &ObjectMeta) -> Result<Option<(u64, u64)>, S3Error> {
    let Some(range) = req.header("range")? else {
        return Ok(None);
    };
    if let Some(v) = req.header("if-range")? {
        let same = match httpdate::parse_http_date(v) {
            Ok(date) => modified(meta) == date,
            Err(_) => v.trim_matches('"') == meta.etag.to_string(),
        };
        if !same {
            return Ok(None);
        }
    }
    parse_range(range, meta.size)
}

/// A range that has to be given in full and to be there, as start and length.
pub(crate) fn exact_range(range: &str, size: u64) -> Result<(u64, u64), S3Error> {
    let number = |s: &str| s.parse::<u64>().ok();
    let range = range.strip_prefix("bytes=").and_then(|r| r.split_once('-'));
    match range.and_then(|(first, last)| Some((number(first)?, number(last)?))) {
        Some((first, last)) if first <= last && last < size => Ok((first, last - first + 1)),
        Some((first, last)) if first <= last => Err(S3Error::INVALID_RANGE),
        _ => Err(S3Error::INVALID_ARGUMENT),
    }
}

/// A part of an object by its number, as start and length.
pub(crate) fn part(number: &str, meta: &ObjectMeta) -> Result<(u64, u64), S3Error> {
    let number = number.parse::<usize>().ok().filter(|n| *n > 0);
    let at = number.ok_or(S3Error::INVALID_ARGUMENT)? - 1;
    match meta.parts.get(at) {
        Some(size) => Ok((meta.parts[..at].iter().sum(), *size)),
        None if meta.parts.is_empty() && at == 0 => Ok((0, meta.size)),
        None => Err(S3Error::INVALID_PART_NUMBER),
    }
}

fn parse_range(range: &str, size: u64) -> Result<Option<(u64, u64)>, S3Error> {
    let parts = range
        .strip_prefix("bytes=")
        .and_then(|r| r.trim().split_once('-'));
    let Some((first, last)) = parts else {
        return Ok(None);
    };
    let number = |s: &str| {
        let digits = !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        digits.then(|| s.parse().unwrap_or(u64::MAX))
    };
    let (start, end) = match (number(first), number(last)) {
        (Some(first), Some(last)) if first <= last => (first, last.min(size.saturating_sub(1))),
        (Some(first), None) if last.is_empty() => (first, size.saturating_sub(1)),
        // The last so many bytes.
        (None, Some(n)) if first.is_empty() => {
            if n == 0 || size == 0 {
                return Err(S3Error::INVALID_RANGE);
            }
            (size.saturating_sub(n), size - 1)
        }
        _ => return Ok(None),
    };
    if start >= size {
        return Err(S3Error::INVALID_RANGE);
    }
    Ok(Some((start, end - start + 1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        let refused = Err(S3Error::INVALID_RANGE);
        for (range, size, want) in [
            ("bytes=0-0", 10, Ok(Some((0, 1)))),
            ("bytes=2-5", 10, Ok(Some((2, 4)))),
            ("bytes=5-", 10, Ok(Some((5, 5)))),
            ("bytes=-3", 10, Ok(Some((7, 3)))),
            ("bytes=-30", 10, Ok(Some((0, 10)))),
            ("bytes=9-99999999999999999999999", 10, Ok(Some((9, 1)))),
            ("bytes=10-", 10, refused),
            ("bytes=10-20", 10, refused),
            ("bytes=-0", 10, refused),
            ("bytes=0-", 0, refused),
            ("bytes=-1", 0, refused),
            ("bytes=5-2", 10, Ok(None)),
            ("bytes=-", 10, Ok(None)),
            ("bytes=0-1,3-4", 10, Ok(None)),
            ("bytes=a-b", 10, Ok(None)),
            ("bytes=+1-2", 10, Ok(None)),
            ("lines=1-2", 10, Ok(None)),
        ] {
            assert_eq!(parse_range(range, size), want, "{range} of {size}");
        }
    }

    #[test]
    fn etag_lists() {
        for yes in ["*", "abc", "\"abc\"", "W/\"abc\"", "\"x\", \"abc\""] {
            assert!(matches(yes, "abc"), "{yes}");
        }
        for no in ["", "\"ab\"", "\"abcd\"", "\"x\",\"y\""] {
            assert!(!matches(no, "abc"), "{no}");
        }
    }
}
