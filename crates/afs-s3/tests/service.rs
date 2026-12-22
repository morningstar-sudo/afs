//! What the server says, as opposed to how connections behave.

mod common;

use std::collections::HashSet;
use std::io::Write;

use afs_s3::Limits;
use common::*;

fn with_client(test: impl Fn(&mut std::net::TcpStream)) {
    on_both(10, Limits::default(), |r| test(&mut connect(r)));
}

#[test]
fn list_buckets() {
    with_client(|c| {
        let r = call(c, "GET", "/", &[], b"");
        assert_eq!(r.status, 200);
        assert_eq!(r.header("content-type"), Some("application/xml"));
        assert_eq!(r.header("server"), Some("AFS"));
        assert!(r.header("date").unwrap().ends_with(" GMT"));
        assert_eq!(
            r.text(),
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Owner><ID>afs</ID><DisplayName>afs</DisplayName></Owner><Buckets></Buckets>\
             </ListAllMyBucketsResult>"
        );
        call(c, "PUT", "/", &[], b"").assert_error(405, "MethodNotAllowed");
        assert_eq!(call(c, "PUT", "/abc", &[], b"").status, 200);
        let r = call(c, "GET", "/", &[], b"");
        assert!(r.text().contains("<Name>abc</Name><CreationDate>20"));
    });
}

#[test]
fn auth_error_codes() {
    let now = unix_now();
    let good = sign("GET", "/", "", &hash(b""), &[], now).head;
    let presigned = |at: i64, expires: &str| {
        let date = amz_date(at);
        format!(
            "GET /?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=key%2F{}%2F\
             us-east-1%2Fs3%2Faws4_request&X-Amz-Date={date}&X-Amz-Expires={expires}\
             &X-Amz-SignedHeaders=host&X-Amz-Signature={} HTTP/1.1\r\nHost: h\r\n\r\n",
            &date[..8],
            "0".repeat(64)
        )
    };
    let skewed = sign("GET", "/", "", &hash(b""), &[], now - 1000).head;
    let cases = [
        (
            "GET / HTTP/1.1\r\nHost: h\r\n\r\n".into(),
            403,
            "AccessDenied",
        ),
        (
            good.replace("Credential=key", "Credential=no"),
            403,
            "InvalidAccessKeyId",
        ),
        (
            good.replace("GET /", "GET /x"),
            403,
            "SignatureDoesNotMatch",
        ),
        (skewed, 403, "RequestTimeTooSkewed"),
        (
            good.replace("host: h", "host: h\r\nx-amz-acl: a"),
            403,
            "AccessDenied",
        ),
        (
            good.replace("Signature=", "Sig="),
            400,
            "AuthorizationHeaderMalformed",
        ),
        (
            good.replace("AWS4-HMAC-SHA256 ", "AWS "),
            400,
            "InvalidRequest",
        ),
        (
            good.replace("sha256: e3", "sha256: "),
            400,
            "InvalidRequest",
        ),
        (
            presigned(now, "0"),
            400,
            "AuthorizationQueryParametersError",
        ),
        (presigned(now - 100, "60"), 403, "AccessDenied"),
        (presigned(now, "60"), 403, "SignatureDoesNotMatch"),
    ];
    with_client(|c| {
        for (raw, status, code) in &cases {
            c.write_all(raw.as_bytes()).unwrap();
            read_reply(c, true).assert_error(*status, code);
        }
    });
}

#[test]
fn missing_things() {
    with_client(|c| {
        for method in ["GET", "DELETE", "PUT"] {
            let r = call(c, method, "/nope/a/b", &[], b"");
            r.assert_error(404, "NoSuchBucket");
        }
        call(c, "GET", "/nope", &[], b"").assert_error(404, "NoSuchBucket");
        assert_eq!(call(c, "HEAD", "/nope", &[], b"").status, 404);
        call(c, "PUT", "/bkt", &[], b"");
        call(c, "GET", "/bkt/k", &[], b"").assert_error(404, "NoSuchKey");
        assert_eq!(call(c, "DELETE", "/bkt/k", &[], b"").status, 204);
        let copy = [("x-amz-copy-source", "/bkt/x")];
        call(c, "PUT", "/bkt/k", &copy, b"").assert_error(501, "NotImplemented");
    });
}

#[test]
fn resource_is_escaped() {
    with_client(|c| {
        c.write_all(b"GET /<&> HTTP/1.1\r\nHost: h\r\n\r\n")
            .unwrap();
        let r = read_reply(c, true);
        assert!(r.text().contains("<Resource>/&lt;&amp;&gt;</Resource>"));
    });
}

#[test]
fn bucket_in_the_host_name() {
    with_client(|c| {
        call(c, "PUT", "/bkt", &[], b"");
        let host = [("host", "bkt.s3.test:9000")];
        assert_eq!(call(c, "PUT", "/a/b", &host, b"hi").status, 200);
        assert_eq!(call(c, "GET", "/bkt/a/b", &[], b"").body, b"hi");
    });
}

#[test]
fn changed_content_is_refused_and_the_old_stays() {
    with_client(|c| {
        call(c, "PUT", "/bkt", &[], b"");
        assert_eq!(call(c, "PUT", "/bkt/k", &[], b"old").status, 200);
        let headers = [("content-length", "3")];
        let signed = sign("PUT", "/bkt/k", "", &hash(b"one"), &headers, unix_now());
        c.write_all(signed.head.as_bytes()).unwrap();
        c.write_all(b"two").unwrap();
        read_reply(c, true).assert_error(400, "XAmzContentSHA256Mismatch");
        for (name, value) in [
            ("content-md5", "AAAAAAAAAAAAAAAAAAAAAA=="),
            ("x-amz-checksum-crc32", "AAAAAA=="),
        ] {
            let r = call(c, "PUT", "/bkt/k", &[(name, value)], b"new");
            r.assert_error(400, "BadDigest");
        }
        for (name, value) in [("content-md5", "AAAA"), ("x-amz-checksum-crc32", "?")] {
            let r = call(c, "PUT", "/bkt/k", &[(name, value)], b"new");
            r.assert_error(400, "InvalidDigest");
        }
        assert_eq!(call(c, "GET", "/bkt/k", &[], b"").body, b"old");
    });
}

/// Sends an `aws-chunked` body. `tamper` may change the bytes on the wire.
fn put_streaming(
    c: &mut std::net::TcpStream,
    payload: &str,
    data: &[u8],
    http_chunked: bool,
    tamper: impl Fn(&mut Vec<u8>),
) -> Reply {
    let is_signed = !payload.contains("UNSIGNED");
    let has_trailer = payload.ends_with("-TRAILER");
    let mut crc = afs_hash::Crc::new(afs_hash::CrcKind::Crc32c);
    crc.update(data);
    let crc = base64(&crc.finish());
    // The size on the wire has to be known before signing it, and does not
    // depend on the signatures.
    let build = |s: &mut Signed| {
        let mut body = Vec::new();
        for piece in data.chunks(100_000).chain([&[][..]]) {
            if is_signed {
                body.extend(s.chunk(piece));
            } else {
                body.extend(format!("{:x}\r\n", piece.len()).bytes());
                body.extend_from_slice(piece);
                body.extend_from_slice(if piece.is_empty() { b"" } else { b"\r\n" });
            }
        }
        if has_trailer && is_signed {
            body.extend(s.trailer("x-amz-checksum-crc32c", &crc));
        } else if has_trailer {
            body.extend(format!("x-amz-checksum-crc32c:{crc}\r\n\r\n").bytes());
        } else {
            body.extend_from_slice(b"\r\n");
        }
        body
    };
    let len = build(&mut sign("PUT", "/", "", payload, &[], 0)).len();
    let (len, decoded) = (len.to_string(), data.len().to_string());
    let mut headers = vec![
        ("content-encoding", "aws-chunked"),
        ("x-amz-decoded-content-length", decoded.as_str()),
        match http_chunked {
            true => ("transfer-encoding", "chunked"),
            false => ("content-length", len.as_str()),
        },
    ];
    if has_trailer {
        headers.push(("x-amz-trailer", "x-amz-checksum-crc32c"));
    }
    let mut signed = sign("PUT", "/bkt/s", "", payload, &headers, unix_now());
    c.write_all(signed.head.as_bytes()).unwrap();
    let mut body = build(&mut signed);
    tamper(&mut body);
    if http_chunked {
        for piece in body.chunks(30_011) {
            c.write_all(format!("{:x}\r\n", piece.len()).as_bytes())
                .unwrap();
            c.write_all(piece).unwrap();
            c.write_all(b"\r\n").unwrap();
        }
        c.write_all(b"0\r\n\r\n").unwrap();
    } else {
        c.write_all(&body).unwrap();
    }
    read_reply(c, true)
}

fn base64(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

const STREAMING: [&str; 3] = [
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
    "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
];

#[test]
fn streaming_uploads() {
    let data: Vec<u8> = (0..350_000u32).map(|i| (i * 7 + i / 256) as u8).collect();
    with_client(|c| {
        call(c, "PUT", "/bkt", &[], b"");
        for payload in STREAMING {
            for http_chunked in [false, true] {
                for size in [0, 1, 1000, data.len()] {
                    let what = format!("{payload} {http_chunked} {size}");
                    let r = put_streaming(c, payload, &data[..size], http_chunked, |_| {});
                    assert_eq!(r.status, 200, "{what}: {}", r.text());
                    let r = call(c, "GET", "/bkt/s", &[], b"");
                    assert!(r.body == data[..size], "{what}");
                    assert_eq!(r.header("content-encoding"), None);
                }
            }
        }
    });
}

#[test]
fn damaged_streaming_uploads_are_refused() {
    on_both(100, Limits::default(), |r| {
        call(&mut connect(r), "PUT", "/bkt", &[], b"");
        for payload in STREAMING {
            // In the data, and in the last signature or checksum.
            for from_end in [false, true] {
                let mut c = connect(r);
                let reply = put_streaming(&mut c, payload, &[b'x'; 5000], false, |body| {
                    let at = if from_end { body.len() - 8 } else { 1000 };
                    body[at] = if body[at] == b'1' { b'2' } else { b'1' };
                });
                assert_eq!(reply.status / 100, 4, "{payload} {from_end}");
                let r = call(&mut connect(r), "GET", "/bkt/s", &[], b"");
                r.assert_error(404, "NoSuchKey");
            }
        }
    });
}

#[test]
fn request_ids_are_unique() {
    on_both(20, Limits::default(), |r| {
        let clients: Vec<_> = (0..4).map(|_| connect(r)).collect();
        let ids: Vec<String> = std::thread::scope(|s| {
            let threads: Vec<_> = clients
                .into_iter()
                .map(|mut c| {
                    s.spawn(move || {
                        let id = |_| {
                            c.write_all(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n").unwrap();
                            let reply = read_reply(&mut c, true);
                            reply.header("x-amz-request-id").unwrap().to_owned()
                        };
                        (0..250).map(id).collect::<Vec<_>>()
                    })
                })
                .collect();
            let ids = threads.into_iter().flat_map(|t| t.join().unwrap());
            ids.collect()
        });
        assert!(ids.iter().all(|i| i.len() == 16));
        assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 1000);
    });
}

#[test]
fn delete_objects_honours_conditions() {
    with_client(|c| {
        call(c, "PUT", "/bkt", &[], b"");
        for key in ["a", "b", "c", "d"] {
            call(c, "PUT", &format!("/bkt/{key}"), &[], b"x");
        }
        let xml = "<Delete><Object><Key>a</Key><ETag>\"no\"</ETag></Object>\
                   <Object><Key>b</Key><VersionId>v1</VersionId></Object>\
                   <Object><Key>c</Key><VersionId>null</VersionId>\
                   <ETag>&quot;9dd4e461268c8034f5c8564e155c67a6&quot;</ETag></Object>\
                   <Object><Key>d</Key><Size>5</Size></Object></Delete>";
        let len = xml.len().to_string();
        let headers = [("content-length", len.as_str())];
        let hash = hash(xml.as_bytes());
        let signed = sign("POST", "/bkt", "delete=", &hash, &headers, unix_now());
        c.write_all(signed.head.as_bytes()).unwrap();
        c.write_all(xml.as_bytes()).unwrap();
        let r = read_reply(c, true);
        for part in [
            "<Key>a</Key><Code>PreconditionFailed</Code>",
            "<Key>b</Key><Code>NoSuchVersion</Code>",
            "<Deleted><Key>c</Key></Deleted>",
            "<Key>d</Key><Code>NotImplemented</Code>",
        ] {
            assert!(r.text().contains(part), "{part} in {}", r.text());
        }
        for (key, status) in [("a", 200), ("b", 200), ("c", 404), ("d", 200)] {
            assert_eq!(
                call(c, "GET", &format!("/bkt/{key}"), &[], b"").status,
                status
            );
        }
    });
}
