//! The signature is the presigned URL example from the AWS documentation.

use afs_auth::*;

const NOW: i64 = 1369353600; // 20130524T000000Z
const SIG: &str = "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";

fn url(expires: &str, sig: &str) -> String {
    format!(
        "GET /test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256\
         &X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request\
         &X-Amz-Date=20130524T000000Z&X-Amz-Expires={expires}&X-Amz-SignedHeaders=host\
         &X-Amz-Signature={sig} HTTP/1.1\r\nHost: examplebucket.s3.amazonaws.com\r\n\r\n"
    )
}

fn check(raw: &str, now: i64) -> Result<AuthContext, AuthError> {
    let verifier = Verifier::new(
        "AKIAIOSFODNN7EXAMPLE".into(),
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
        "us-east-1".into(),
    );
    verifier.verify(
        &afs_http::parse_head(raw.as_bytes()).unwrap().unwrap().0,
        now,
    )
}

#[test]
fn aws_example() {
    let ctx = check(&url("86400", SIG), NOW).unwrap();
    assert_eq!(ctx.payload, Payload::Unsigned);
}

#[test]
fn expiry_boundary() {
    let u = url("86400", SIG);
    assert!(check(&u, NOW + 86400).is_ok());
    assert_eq!(check(&u, NOW + 86401).unwrap_err(), AuthError::Expired);
    assert!(check(&u, NOW - 900).is_ok());
    assert_eq!(check(&u, NOW - 901).unwrap_err(), AuthError::Skewed);
}

#[test]
fn bad_expires() {
    for e in ["0", "-1", "604801", "x", "", "99999999999999999999"] {
        assert_eq!(
            check(&url(e, SIG), NOW).unwrap_err(),
            AuthError::MalformedQuery,
            "{e}"
        );
    }
    assert_eq!(
        check(&url("3600", SIG), NOW).unwrap_err(),
        AuthError::Mismatch
    );
}

#[test]
fn malformed_query() {
    let good = url("86400", SIG);
    for (from, to) in [
        ("&X-Amz-SignedHeaders=host", ""),
        ("X-Amz-Date=20130524T000000Z", "X-Amz-Date=20130524"),
        ("X-Amz-Credential=AKIA", "X-Amz-Credential=%zz"),
        ("AWS4-HMAC-SHA256", "AWS4-ECDSA-P256-SHA256"),
        (SIG, "abc"),
    ] {
        assert_eq!(
            check(&good.replacen(from, to, 1), NOW).unwrap_err(),
            AuthError::MalformedQuery,
            "{to}"
        );
    }
}

#[test]
fn header_and_query_together_rejected() {
    let r = url("86400", SIG).replace("\r\n\r\n", "\r\nAuthorization: AWS4-HMAC-SHA256 x\r\n\r\n");
    assert_eq!(check(&r, NOW).unwrap_err(), AuthError::MalformedQuery);
}

#[test]
fn old_style_presigned_is_unsupported() {
    let r = "GET /k?AWSAccessKeyId=a&Expires=1&Signature=s HTTP/1.1\r\nHost: h\r\n\r\n";
    assert_eq!(check(r, NOW).unwrap_err(), AuthError::UnsupportedV2);
}
