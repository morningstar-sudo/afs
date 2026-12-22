use afs_http::*;

const OK: &[u8] = b"GET /b/k?list-type=2&x HTTP/1.1\r\nHost: h\r\nX-Amz-Date: d\r\n\r\n";

fn req(extra: &str) -> Vec<u8> {
    format!("PUT / HTTP/1.1\r\nHost: h\r\n{extra}\r\n").into_bytes()
}

#[test]
fn no_length_without_a_body() {
    for status in [204, 304] {
        let mut out = Vec::new();
        write_head(&mut out, status, &[], 0, true);
        assert!(!String::from_utf8(out).unwrap().contains("content-length"));
    }
}

#[test]
fn parses_head() {
    let (h, n) = parse_head(OK).unwrap().unwrap();
    assert_eq!(
        (h.method, h.path, h.query, n),
        ("GET", "/b/k", "list-type=2&x", OK.len())
    );
    assert_eq!(h.header("x-amz-date"), Some(&b"d"[..]));
    assert_eq!(h.header("x-missing"), None);
    assert_eq!(h.headers().count(), 2);
    assert!(h.keep_alive && matches!(h.body, BodyLen::None));
}

#[test]
fn every_prefix_is_incomplete() {
    for i in 0..OK.len() {
        assert!(matches!(parse_head(&OK[..i]), Ok(None)), "at {i}");
    }
}

#[test]
fn reports_body_length() {
    let r = req("Content-Length: 12\r\n");
    let h = parse_head(&r).unwrap().unwrap().0;
    assert!(matches!(h.body, BodyLen::Length(12)));
    let r = req("Transfer-Encoding: Chunked\r\n");
    let h = parse_head(&r).unwrap().unwrap().0;
    assert!(matches!(h.body, BodyLen::Chunked));
}

#[test]
fn rejects_ambiguous_framing() {
    for e in [
        "Content-Length: 1\r\nContent-Length: 2\r\n",
        "Content-Length: 1\r\nContent-Length: 1\r\n",
        "Content-Length: 1\r\nTransfer-Encoding: chunked\r\n",
        "Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n",
        "Content-Length: +1\r\n",
        "Content-Length: \r\n",
        "Content-Length: 99999999999999999999999\r\n",
        "Transfer-Encoding: gzip\r\n",
        "Host: other\r\n",
    ] {
        assert!(
            matches!(parse_head(&req(e)), Err(ParseError::Malformed)),
            "{e}"
        );
    }
    for r in [
        "GET / HTTP/1.1\r\n\r\n",
        "GET http://h/ HTTP/1.1\r\nHost: h\r\n\r\n",
        "OPTIONS * HTTP/1.1\r\nHost: h\r\n\r\n",
        "\x16\x03\x01\x02\x00\x01\x00\x01\r\n\r\n",
    ] {
        assert!(
            matches!(parse_head(r.as_bytes()), Err(ParseError::Malformed)),
            "{r}"
        );
    }
}

#[test]
fn connection_header() {
    for close in ["close", "Close", "keep-alive, close"] {
        let r = req(&format!("Connection: {close}\r\n"));
        assert!(!parse_head(&r).unwrap().unwrap().0.keep_alive, "{close}");
    }
    let r = b"GET / HTTP/1.0\r\nHost: h\r\n\r\n";
    assert!(!parse_head(r).unwrap().unwrap().0.keep_alive);
}

#[test]
fn oversized_head() {
    let mut r = b"GET / HTTP/1.1\r\nHost: h\r\nX: ".to_vec();
    r.resize(MAX_HEAD + 1, b'a');
    assert!(matches!(parse_head(&r), Err(ParseError::TooLarge)));
    r.extend_from_slice(b"\r\n\r\n");
    assert!(matches!(parse_head(&r), Err(ParseError::TooLarge)));
    let many = req(&"X: y\r\n".repeat(100));
    assert!(matches!(parse_head(&many), Err(ParseError::TooLarge)));
}

#[test]
fn encoding() {
    let mut s = String::new();
    uri_encode("a b+c/é~".as_bytes(), true, &mut s);
    assert_eq!(s, "a%20b%2Bc/%C3%A9~");
    s.clear();
    uri_encode(b"a/b", false, &mut s);
    assert_eq!(s, "a%2Fb");
    assert_eq!(percent_decode("a%20b+c").unwrap(), b"a b+c");
    for bad in ["%", "%2", "%zz", "a%é"] {
        assert_eq!(percent_decode(bad), None);
    }
}

#[test]
fn splits_query() {
    let got: Vec<_> = query_pairs("a=1&uploads&&k=v=w&=x").collect();
    assert_eq!(got, [("a", "1"), ("uploads", ""), ("k", "v=w"), ("", "x")]);
    assert_eq!(query_pairs("").count(), 0);
}

#[test]
fn response_head() {
    let mut v = Vec::new();
    write_head(
        &mut v,
        404,
        &[("content-type", "application/xml")],
        7,
        false,
    );
    assert_eq!(
        String::from_utf8(v).unwrap(),
        "HTTP/1.1 404 Not Found\r\ncontent-type: application/xml\r\ncontent-length: 7\r\nconnection: close\r\n\r\n"
    );
    let mut v = Vec::new();
    write_head(&mut v, 200, &[], 0, true);
    assert_eq!(v, b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
}
