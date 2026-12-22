use afs_hash::{hex, hmac_sha256, sha256};
use afs_http::{Head, percent_decode, query_pairs, uri_encode};

pub(crate) const ALGORITHM: &str = "AWS4-HMAC-SHA256";

/// SHA-256 of the canonical request. `None` when the request cannot be
/// canonicalised: a broken `%` escape, or a signed header that was not sent.
pub(crate) fn request_hash(head: &Head<'_>, signed: &str, payload: &[u8]) -> Option<[u8; 32]> {
    let mut text = String::with_capacity(512);
    text.push_str(head.method);
    text.push('\n');
    // S3 encodes the path once and never normalises `..` or `//`.
    uri_encode(&percent_decode(head.path)?, true, &mut text);
    text.push('\n');
    push_query(head.query, &mut text)?;
    text.push('\n');

    let mut out = text.into_bytes();
    for name in signed.split(';') {
        out.extend_from_slice(name.as_bytes());
        out.push(b':');
        let mut found = false;
        for (n, value) in head.headers() {
            if n.eq_ignore_ascii_case(name) {
                if found {
                    out.push(b',');
                }
                push_header_value(value, &mut out);
                found = true;
            }
        }
        if !found {
            return None;
        }
        out.push(b'\n');
    }
    out.push(b'\n');
    out.extend_from_slice(signed.as_bytes());
    out.push(b'\n');
    out.extend_from_slice(payload);
    Some(sha256(&out))
}

fn push_query(query: &str, out: &mut String) -> Option<()> {
    let encode = |s: &str| {
        let mut e = String::with_capacity(s.len());
        uri_encode(&percent_decode(s)?, false, &mut e);
        Some(e)
    };
    let mut pairs = query_pairs(query)
        .filter(|(name, _)| *name != "X-Amz-Signature")
        .map(|(name, value)| Some((encode(name)?, encode(value)?)))
        .collect::<Option<Vec<_>>>()?;
    pairs.sort_unstable();
    for (i, (name, value)) in pairs.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(name);
        out.push('=');
        out.push_str(value);
    }
    Some(())
}

/// Trims the value and turns each run of spaces into one.
fn push_header_value(value: &[u8], out: &mut Vec<u8>) {
    let words = value.split(|b| matches!(b, b' ' | b'\t'));
    for (i, word) in words.filter(|w| !w.is_empty()).enumerate() {
        if i > 0 {
            out.push(b' ');
        }
        out.extend_from_slice(word);
    }
}

pub(crate) fn signing_key(secret: &str, date: &str, region: &str) -> [u8; 32] {
    let key = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let key = hmac_sha256(&key, region.as_bytes());
    let key = hmac_sha256(&key, b"s3");
    hmac_sha256(&key, b"aws4_request")
}

pub(crate) fn signature(
    key: &[u8; 32],
    amz_date: &str,
    scope: &str,
    request: &[u8; 32],
) -> [u8; 32] {
    let mut text = format!("{ALGORITHM}\n{amz_date}\n{scope}\n").into_bytes();
    text.extend_from_slice(&hex(request));
    hmac_sha256(key, &text)
}
