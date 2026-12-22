use std::collections::HashSet;

use afs_auth::Verifier;
use afs_hash::{hex, hmac_sha256, sha256};
use afs_http::{parse_head, percent_decode, uri_encode};
use afs_s3::{Response, Service};

const NOW: i64 = 1369353600; // 20130524T000000Z
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

fn service() -> Service {
    Service::new(Verifier::new(
        "AKIAIOSFODNN7EXAMPLE".into(),
        SECRET.into(),
        "us-east-1".into(),
    ))
}

fn text(b: &[u8]) -> String {
    String::from_utf8(b.to_vec()).unwrap()
}

/// Signs a request without a query string.
fn signed(method: &str, path: &str, body: &[u8]) -> String {
    let digest = text(&hex(&sha256(body)));
    let mut canonical_path = String::new();
    uri_encode(&percent_decode(path).unwrap(), true, &mut canonical_path);
    let names = "host;x-amz-content-sha256;x-amz-date";
    let request = format!(
        "{method}\n{canonical_path}\n\nhost:h\nx-amz-content-sha256:{digest}\n\
         x-amz-date:20130524T000000Z\n\n{names}\n{digest}"
    );
    let scope = "20130524/us-east-1/s3/aws4_request";
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n20130524T000000Z\n{scope}\n{}",
        text(&hex(&sha256(request.as_bytes())))
    );
    let mut key = format!("AWS4{SECRET}").into_bytes();
    for part in scope.split('/') {
        key = hmac_sha256(&key, part.as_bytes()).to_vec();
    }
    let signature = text(&hex(&hmac_sha256(&key, to_sign.as_bytes())));
    format!(
        "{method} {path} HTTP/1.1\r\nHost: h\r\nx-amz-content-sha256: {digest}\r\n\
         x-amz-date: 20130524T000000Z\r\nAuthorization: AWS4-HMAC-SHA256 \
         Credential=AKIAIOSFODNN7EXAMPLE/{scope},SignedHeaders={names},Signature={signature}\r\n\r\n"
    )
}

fn handle(raw: &str, body: &[u8], now: i64) -> Response {
    service().handle(&parse_head(raw.as_bytes()).unwrap().unwrap().0, body, now)
}

fn header<'a>(r: &'a Response, name: &str) -> &'a str {
    let found = r.headers.iter().find(|(n, _)| *n == name);
    &found.unwrap_or_else(|| panic!("no {name}")).1
}

#[track_caller]
fn assert_error(r: &Response, status: u16, code: &str) {
    let body = text(&r.body);
    assert_eq!(r.status, status, "{body}");
    assert!(body.contains(&format!("<Code>{code}</Code>")), "{body}");
    assert!(body.contains(header(r, "x-amz-request-id")), "{body}");
}

#[test]
fn list_buckets_empty() {
    let r = handle(&signed("GET", "/", b""), b"", NOW);
    assert_eq!(r.status, 200);
    assert_eq!(header(&r, "content-type"), "application/xml");
    assert_eq!(header(&r, "server"), "AFS");
    assert_eq!(header(&r, "date"), "Fri, 24 May 2013 00:00:00 GMT");
    assert_eq!(
        text(&r.body),
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Owner><ID>afs</ID><DisplayName>afs</DisplayName></Owner><Buckets></Buckets>\
         </ListAllMyBucketsResult>"
    );
}

#[test]
fn anonymous_denied() {
    let r = handle("GET / HTTP/1.1\r\nHost: h\r\n\r\n", b"", NOW);
    assert_error(&r, 403, "AccessDenied");
}

#[test]
fn auth_error_codes() {
    let good = signed("GET", "/", b"");
    let presigned = |date: &str, expires: &str| {
        format!(
            "GET /?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2F\
             us-east-1%2Fs3%2Faws4_request&X-Amz-Date={date}&X-Amz-Expires={expires}\
             &X-Amz-SignedHeaders=host&X-Amz-Signature={} HTTP/1.1\r\nHost: h\r\n\r\n",
            "0".repeat(64)
        )
    };
    let date = "20130524T000000Z";
    for (raw, now, status, code) in [
        (
            good.replace("AKIAIOS", "AKIANOT"),
            NOW,
            403,
            "InvalidAccessKeyId",
        ),
        (
            good.replace("GET /", "GET /x"),
            NOW,
            403,
            "SignatureDoesNotMatch",
        ),
        (good.clone(), NOW + 901, 403, "RequestTimeTooSkewed"),
        (
            good.replace("Host: h", "Host: h\r\nx-amz-acl: a"),
            NOW,
            403,
            "AccessDenied",
        ),
        (
            good.replace("Signature=", "Sig="),
            NOW,
            400,
            "AuthorizationHeaderMalformed",
        ),
        (
            good.replace("AWS4-HMAC-SHA256 ", "AWS "),
            NOW,
            400,
            "InvalidRequest",
        ),
        (
            good.replace("sha256: e3", "sha256: "),
            NOW,
            400,
            "InvalidRequest",
        ),
        (
            presigned(date, "0"),
            NOW,
            400,
            "AuthorizationQueryParametersError",
        ),
        (presigned(date, "60"), NOW + 61, 403, "AccessDenied"),
        (presigned(date, "60"), NOW, 403, "SignatureDoesNotMatch"),
    ] {
        assert_error(&handle(&raw, b"", now), status, code);
    }
}

#[test]
fn unknown_bucket() {
    for (method, path) in [
        ("GET", "/nope"),
        ("HEAD", "/nope"),
        ("DELETE", "/nope"),
        ("GET", "/nope/a%20b/c"),
    ] {
        let r = handle(&signed(method, path, b""), b"", NOW);
        assert_error(&r, 404, "NoSuchBucket");
    }
}

#[test]
fn unimplemented() {
    let r = handle(&signed("PUT", "/b", b""), b"", NOW);
    assert_error(&r, 501, "NotImplemented");
    let r = handle(&signed("PUT", "/", b""), b"", NOW);
    assert_error(&r, 405, "MethodNotAllowed");
}

#[test]
fn body_hash_checked() {
    let raw = signed("PUT", "/b", b"one");
    assert_error(&handle(&raw, b"one", NOW), 501, "NotImplemented");
    assert_error(&handle(&raw, b"two", NOW), 400, "XAmzContentSHA256Mismatch");
}

#[test]
fn message_is_escaped() {
    let r = handle("GET /<&> HTTP/1.1\r\nHost: h\r\n\r\n", b"", NOW);
    let body = text(&r.body);
    assert!(
        body.contains("<Resource>/&lt;&amp;&gt;</Resource>"),
        "{body}"
    );
}

#[test]
fn request_ids_are_unique_across_threads() {
    let svc = service();
    let ids: Vec<String> = std::thread::scope(|s| {
        let threads: Vec<_> = (0..4)
            .map(|_| {
                s.spawn(|| {
                    let raw = b"GET / HTTP/1.1\r\nHost: h\r\n\r\n";
                    let head = parse_head(raw).unwrap().unwrap().0;
                    (0..1000)
                        .map(|_| header(&svc.handle(&head, b"", NOW), "x-amz-request-id").into())
                        .collect::<Vec<String>>()
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    assert!(ids.iter().all(|i| i.len() == 16));
    assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 4000);
}
