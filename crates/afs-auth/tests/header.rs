//! `RANGE` and `LIST` are the examples from the AWS SigV4 documentation.
//! `BUCKETS` and `ENC` come from an independent Python implementation that
//! reproduces both of them.

use afs_auth::*;

const NOW: i64 = 1369353600; // 20130524T000000Z
const E: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const AWS: &str = "examplebucket.s3.amazonaws.com";
const LOCAL: &str = "127.0.0.1:9000";
const SH: &str = "host;x-amz-content-sha256;x-amz-date";
const RANGE: &str = "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41";
const LIST: &str = "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7";
const BUCKETS: &str = "b7aa7741cd5d68e615f5bfb3f5f98a243d2fe0be0737984c3ca0d4b548bb24aa";
const ENC: &str = "f5ad9835b3ec10bc16692ae5e0d4500b84391fcd87809675dd4c62ed0d00cb70";

fn verifier() -> Verifier {
    Verifier::new(
        "AKIAIOSFODNN7EXAMPLE".into(),
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
        "us-east-1".into(),
    )
}

fn req(target: &str, host: &str, signed: &str, extra: &str, sig: &str) -> Vec<u8> {
    format!(
        "GET {target} HTTP/1.1\r\nHost: {host}\r\n{extra}x-amz-content-sha256: {E}\r\n\
         x-amz-date: 20130524T000000Z\r\n\
         Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,\
         SignedHeaders={signed},Signature={sig}\r\n\r\n"
    )
    .into_bytes()
}

fn check(raw: &[u8], now: i64) -> Result<AuthContext, AuthError> {
    verifier().verify(&afs_http::parse_head(raw).unwrap().unwrap().0, now)
}

#[test]
fn accepts_known_vectors() {
    let range_sh = "host;range;x-amz-content-sha256;x-amz-date";
    check(
        &req("/test.txt", AWS, range_sh, "Range: bytes=0-9\r\n", RANGE),
        NOW,
    )
    .unwrap();
    check(&req("/?max-keys=2&prefix=J", AWS, SH, "", LIST), NOW).unwrap();
    check(&req("/?prefix=J&max-keys=2", AWS, SH, "", LIST), NOW).unwrap();
    let ctx = check(&req("/", LOCAL, SH, "", BUCKETS), NOW).unwrap();
    assert!(matches!(ctx.payload, Payload::Sha256(h) if h == afs_hash::EMPTY_SHA256));
    assert_eq!(ctx.scope, "20130524/us-east-1/s3/aws4_request");
    assert_eq!(ctx.amz_date, "20130524T000000Z");
    assert_eq!(&afs_hash::hex(&ctx.signature), BUCKETS.as_bytes());
}

#[test]
fn accepts_spaces_after_commas() {
    let r = String::from_utf8(req("/", LOCAL, SH, "", BUCKETS)).unwrap();
    let r = r
        .replace(",SignedHeaders", ", SignedHeaders")
        .replace(",Signature", ", Signature");
    check(r.as_bytes(), NOW).unwrap();
}

#[test]
fn canonicalises_special_characters() {
    for t in [
        "/b/a%20b%2Bc/%C3%A9?uploads&prefix=x%2Fy%20z",
        "/b/a%20b+c/%c3%a9?prefix=x/y%20z&uploads=",
    ] {
        assert!(check(&req(t, LOCAL, SH, "", ENC), NOW).is_ok(), "{t}");
    }
}

#[test]
fn rejects_tampering() {
    let err = |r: Vec<u8>| check(&r, NOW).unwrap_err();
    assert_eq!(err(req("/x", LOCAL, SH, "", BUCKETS)), AuthError::Mismatch);
    assert_eq!(
        err(req("/", LOCAL, SH, "", &BUCKETS.replace('b', "c"))),
        AuthError::Mismatch
    );
    assert_eq!(
        err(req("/", LOCAL, SH, "x-amz-acl: public-read\r\n", BUCKETS)),
        AuthError::UnsignedHeader
    );
    let no_host = "x-amz-content-sha256;x-amz-date";
    assert_eq!(
        err(req("/", LOCAL, no_host, "", BUCKETS)),
        AuthError::UnsignedHeader
    );
    let absent = "host;x-amz-content-sha256;x-amz-date;x-not-sent";
    assert_eq!(
        err(req("/", LOCAL, absent, "", BUCKETS)),
        AuthError::Mismatch
    );
}

#[test]
fn clock_skew_boundary() {
    let r = req("/", LOCAL, SH, "", BUCKETS);
    for d in [-900, 900] {
        assert!(check(&r, NOW + d).is_ok());
    }
    for d in [-901, 901] {
        assert_eq!(check(&r, NOW + d).unwrap_err(), AuthError::Skewed);
    }
}

#[test]
fn malformed_input_never_panics() {
    let good = String::from_utf8(req("/", LOCAL, SH, "", BUCKETS)).unwrap();
    let date = "x-amz-date: 20130524T000000Z";
    for (from, to, want) in [
        (
            date,
            "x-amz-date: 20130230T000000Z",
            AuthError::MalformedHeader,
        ),
        (
            date,
            "x-amz-date: 2013é524T00000Z",
            AuthError::MalformedHeader,
        ),
        (date, "x-other: 1", AuthError::MalformedHeader),
        ("/20130524/", "/20130525/", AuthError::MalformedHeader),
        ("/us-east-1/", "/eu-west-1/", AuthError::MalformedHeader),
        ("AKIAIOSFODNN7EXAMPLE", "AKIANOBODY", AuthError::UnknownKey),
        ("Signature=b7", "Signature=", AuthError::MalformedHeader),
        (",Signature=", ",Sig=", AuthError::MalformedHeader),
        ("AWS4-HMAC-SHA256 ", "AWS ", AuthError::UnsupportedV2),
        ("AWS4-HMAC-SHA256 ", "Basic ", AuthError::MalformedHeader),
        (E, "abc", AuthError::BadContentSha256),
    ] {
        let got = check(good.replacen(from, to, 1).as_bytes(), NOW).unwrap_err();
        assert_eq!(got, want, "{to}");
    }
    let anonymous = b"GET / HTTP/1.1\r\nHost: h\r\n\r\n";
    assert_eq!(check(anonymous, NOW).unwrap_err(), AuthError::Missing);
}

#[test]
fn recognises_every_payload_kind() {
    // The payload is judged before the signature, so a wrong signature with an
    // accepted payload reports Mismatch and an unknown payload does not.
    let good = String::from_utf8(req("/", LOCAL, SH, "", BUCKETS)).unwrap();
    for p in [
        "UNSIGNED-PAYLOAD",
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
    ] {
        let got = check(good.replacen(E, p, 1).as_bytes(), NOW).unwrap_err();
        assert_eq!(got, AuthError::Mismatch, "{p}");
    }
}

#[test]
fn verifiers_do_not_share_keys() {
    // Both run on this thread, on the same day, with different secrets.
    let other = Verifier::new(
        "AKIAIOSFODNN7EXAMPLE".into(),
        "another secret".into(),
        "us-east-1".into(),
    );
    let good = verifier();
    let raw = req("/", LOCAL, SH, "", BUCKETS);
    let head = afs_http::parse_head(&raw).unwrap().unwrap().0;
    for _ in 0..2 {
        assert!(good.verify(&head, NOW).is_ok());
        assert_eq!(other.verify(&head, NOW).unwrap_err(), AuthError::Mismatch);
    }
}
