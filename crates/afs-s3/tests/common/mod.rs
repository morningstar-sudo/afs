//! A server with an empty store, and a client that signs by itself.
#![allow(dead_code)] // each test file uses its own part of this

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use afs_auth::Verifier;
use afs_hash::{hex, hmac_sha256, sha256};
use afs_io::{IoMode, Server, ServerConfig, Shutdown};
use afs_s3::{ETagMode, Limits, Service, Worker, serve_conn};
use afs_store::{Options, Store};

pub struct Running {
    pub addr: SocketAddr,
    pub shutdown: Shutdown,
    pub server: Server,
    pub dir: tempfile::TempDir,
}

pub fn start(io: IoMode, max_conns_per_worker: usize, limits: Limits) -> Running {
    let shutdown = Shutdown::new();
    let service = Arc::new(Service {
        verifier: Verifier::new("key".into(), "secret".into(), "us-east-1".into()),
        region: "us-east-1".into(),
        etag: ETagMode::Md5,
        domain: Some("s3.test".into()),
    });
    let cfg = ServerConfig {
        addr: "127.0.0.1:0".parse().unwrap(),
        workers: 1,
        io,
        max_conns_per_worker,
    };
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(Options {
        meta_cache: 8 << 20,
        segment_size: 4 << 20,
        ..Options::new(dir.path())
    })
    .unwrap();
    let server = Server::start_with(cfg, shutdown.clone(), move |i| {
        let worker = Rc::new(Worker::new(service.clone(), store.worker(i)));
        Ok(move |conn| serve_conn(worker.clone(), conn, limits))
    })
    .unwrap();
    Running {
        addr: server.local_addr(),
        shutdown,
        server,
        dir,
    }
}

/// Runs a test on both backends and checks that the server stops cleanly.
pub fn on_both(max_conns: usize, limits: Limits, test: impl Fn(&Running)) {
    for io in [IoMode::Uring, IoMode::Epoll] {
        let running = start(io, max_conns, limits);
        test(&running);
        running.shutdown.trigger();
        assert!(running.server.join(Duration::from_secs(5)), "{io:?}");
    }
}

pub fn connect(r: &Running) -> TcpStream {
    let c = TcpStream::connect(r.addr).unwrap();
    c.set_nodelay(true).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c
}

pub struct Reply {
    pub status: u16,
    pub head: String,
    pub body: Vec<u8>,
}

impl Reply {
    pub fn header(&self, name: &str) -> Option<&str> {
        let mut lines = self.head.lines();
        lines.find_map(|l| l.strip_prefix(name)?.strip_prefix(": "))
    }

    pub fn text(&self) -> &str {
        str::from_utf8(&self.body).unwrap()
    }

    #[track_caller]
    pub fn assert_error(&self, status: u16, code: &str) {
        let body = self.text();
        assert_eq!(self.status, status, "{body}");
        assert!(body.contains(&format!("<Code>{code}</Code>")), "{body}");
        let id = self.header("x-amz-request-id").unwrap();
        assert!(body.contains(id), "{body}");
    }
}

/// Reads one response, and not a byte past it.
pub fn read_reply(c: &mut TcpStream, has_body: bool) -> Reply {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut b = [0];
        c.read_exact(&mut b).unwrap();
        head.push(b[0]);
    }
    let head = String::from_utf8(head).unwrap();
    let mut reply = Reply {
        status: head[9..12]
            .parse()
            .unwrap_or_else(|_| panic!("not an answer: {head:?}")),
        head,
        body: vec![],
    };
    let len = reply.header("content-length").unwrap_or("0");
    let len = len.parse().unwrap();
    reply.body = vec![0; if has_body { len } else { 0 }];
    c.read_exact(&mut reply.body).unwrap();
    reply
}

pub fn text(b: &[u8]) -> String {
    String::from_utf8(b.to_vec()).unwrap()
}

pub fn hash(data: &[u8]) -> String {
    text(&hex(&sha256(data)))
}

pub fn unix_now() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_secs() as i64
}

/// A time as in `x-amz-date`.
pub fn amz_date(secs: i64) -> String {
    let (mut days, secs) = (secs / 86400, secs % 86400);
    let mut year = 1970;
    let is_leap = |y| y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    while days >= 365 + i64::from(is_leap(year)) {
        days -= 365 + i64::from(is_leap(year));
        year += 1;
    }
    let february = 28 + i64::from(is_leap(year));
    let mut month = 1;
    for len in [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31] {
        if days < len {
            break;
        }
        days -= len;
        month += 1;
    }
    let (day, h, m, s) = (days + 1, secs / 3600, secs / 60 % 60, secs % 60);
    format!("{year:04}{month:02}{day:02}T{h:02}{m:02}{s:02}Z")
}

/// A signed request head, and what signatures of chunks build on.
pub struct Signed {
    pub head: String,
    date: String,
    scope: String,
    key: Vec<u8>,
    previous: String,
}

/// Signs a request whose path needs no encoding. `query` must be sorted.
pub fn sign(
    method: &str,
    path: &str,
    query: &str,
    payload: &str,
    headers: &[(&str, &str)],
    at: i64,
) -> Signed {
    let date = amz_date(at);
    let mut all = vec![
        ("host", "h"),
        ("x-amz-content-sha256", payload),
        ("x-amz-date", date.as_str()),
    ];
    all.retain(|(name, _)| !headers.iter().any(|(n, _)| n == name));
    all.extend(headers);
    all.sort();
    let lines: String = all.iter().map(|(n, v)| format!("{n}:{v}\n")).collect();
    let names: Vec<_> = all.iter().map(|(n, _)| *n).collect();
    let names = names.join(";");
    let request = format!("{method}\n{path}\n{query}\n{lines}\n{names}\n{payload}");
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        hash(request.as_bytes())
    );
    let mut key = b"AWS4secret".to_vec();
    for part in scope.split('/') {
        key = hmac_sha256(&key, part.as_bytes()).to_vec();
    }
    let signature = text(&hex(&hmac_sha256(&key, to_sign.as_bytes())));
    let lines: String = all.iter().map(|(n, v)| format!("{n}: {v}\r\n")).collect();
    let target = match query {
        "" => path.to_owned(),
        _ => format!("{path}?{query}"),
    };
    let head = format!(
        "{method} {target} HTTP/1.1\r\n{lines}Authorization: AWS4-HMAC-SHA256 \
         Credential=key/{scope},SignedHeaders={names},Signature={signature}\r\n\r\n"
    );
    Signed {
        head,
        date,
        scope,
        key,
        previous: signature,
    }
}

impl Signed {
    fn next(&mut self, kind: &str, rest: &str) -> String {
        let text_to_sign = format!(
            "AWS4-HMAC-SHA256-{kind}\n{}\n{}\n{}\n{rest}",
            self.date, self.scope, self.previous
        );
        self.previous = text(&hex(&hmac_sha256(&self.key, text_to_sign.as_bytes())));
        self.previous.clone()
    }

    pub fn chunk(&mut self, data: &[u8]) -> Vec<u8> {
        let signature = self.next("PAYLOAD", &format!("{}\n{}", hash(b""), hash(data)));
        let mut out = format!("{:x};chunk-signature={signature}\r\n", data.len()).into_bytes();
        out.extend_from_slice(data);
        if !data.is_empty() {
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    pub fn trailer(&mut self, name: &str, value: &str) -> Vec<u8> {
        let signature = self.next("TRAILER", &hash(format!("{name}:{value}\n").as_bytes()));
        format!("{name}:{value}\r\nx-amz-trailer-signature:{signature}\r\n\r\n").into_bytes()
    }
}

/// Sends a signed request and reads the answer.
pub fn call(
    c: &mut TcpStream,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Reply {
    let len = body.len().to_string();
    let mut all = headers.to_vec();
    if !body.is_empty() || method == "PUT" {
        all.push(("content-length", &len));
    }
    let signed = sign(method, path, "", &hash(body), &all, unix_now());
    c.write_all(signed.head.as_bytes()).unwrap();
    c.write_all(body).unwrap();
    read_reply(c, method != "HEAD")
}
