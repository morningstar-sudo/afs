use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use afs_auth::Verifier;
use afs_io::{IoMode, Server, ServerConfig, Shutdown};
use afs_s3::{Limits, Service, serve_conn};

const GET: &[u8] = b"GET /b HTTP/1.1\r\nHost: h\r\n\r\n";

struct Running {
    addr: SocketAddr,
    shutdown: Shutdown,
    server: Server,
}

fn start(io: IoMode, max_conns_per_worker: usize, limits: Limits) -> Running {
    let shutdown = Shutdown::new();
    let verifier = Verifier::new("key".into(), "secret".into(), "us-east-1".into());
    let service = Arc::new(Service::new(verifier));
    let cfg = ServerConfig {
        addr: "127.0.0.1:0".parse().unwrap(),
        workers: 1,
        io,
        max_conns_per_worker,
    };
    let server = Server::start(cfg, shutdown.clone(), move |conn| {
        serve_conn(service.clone(), conn, limits)
    })
    .unwrap();
    Running {
        addr: server.local_addr(),
        shutdown,
        server,
    }
}

/// Runs a test on both backends and checks that the server stops cleanly.
fn on_both(max_conns: usize, limits: Limits, test: impl Fn(&Running)) {
    for io in [IoMode::Uring, IoMode::Epoll] {
        let running = start(io, max_conns, limits);
        test(&running);
        running.shutdown.trigger();
        assert!(running.server.join(Duration::from_secs(5)), "{io:?}");
    }
}

fn connect(r: &Running) -> TcpStream {
    let c = TcpStream::connect(r.addr).unwrap();
    c.set_nodelay(true).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c
}

struct Reply {
    status: u16,
    head: String,
    body: String,
}

/// Reads one response, and not a byte past it.
fn read_reply(c: &mut TcpStream, has_body: bool) -> Reply {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut b = [0];
        c.read_exact(&mut b).unwrap();
        head.push(b[0]);
    }
    let head = String::from_utf8(head).unwrap();
    let len = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut body = vec![0; if has_body { len } else { 0 }];
    c.read_exact(&mut body).unwrap();
    Reply {
        status: head[9..12].parse().unwrap(),
        head,
        body: String::from_utf8(body).unwrap(),
    }
}

#[track_caller]
fn assert_closed(c: &mut TcpStream) {
    let mut rest = Vec::new();
    c.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, b"");
}

/// Sends `raw`, then expects this error and a closed connection.
#[track_caller]
fn assert_refused(r: &Running, raw: &[u8], status: u16, code: &str) {
    let mut c = connect(r);
    c.write_all(raw).unwrap();
    let reply = read_reply(&mut c, true);
    assert_eq!(reply.status, status);
    assert!(reply.head.contains("connection: close"), "{}", reply.head);
    assert!(reply.body.contains(&format!("<Code>{code}</Code>")));
    assert_closed(&mut c);
}

#[test]
fn byte_by_byte() {
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        for b in GET {
            c.write_all(&[*b]).unwrap();
        }
        let reply = read_reply(&mut c, true);
        assert_eq!(reply.status, 403);
        assert!(reply.body.contains("<Resource>/b</Resource>"));
    });
}

#[test]
fn pipelined() {
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        let put = "PUT /one HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhello";
        c.write_all(&[put.as_bytes(), GET, &GET[..9]].concat())
            .unwrap();
        assert!(read_reply(&mut c, true).body.contains("/one<"));
        assert!(read_reply(&mut c, true).body.contains("/b<"));
        c.write_all(&GET[9..]).unwrap();
        assert!(read_reply(&mut c, true).body.contains("/b<"));
    });
}

#[test]
fn keep_alive_reuses_connection() {
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        for _ in 0..100 {
            c.write_all(GET).unwrap();
            let reply = read_reply(&mut c, true);
            assert_eq!(reply.status, 403);
            assert!(!reply.head.contains("connection: close"));
        }
    });
}

#[test]
fn connection_close_is_honoured() {
    on_both(10, Limits::default(), |r| {
        let raw = b"GET / HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n";
        assert_refused(r, raw, 403, "AccessDenied");
    });
}

#[test]
fn head_has_no_body() {
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        c.write_all(b"HEAD / HTTP/1.1\r\nHost: h\r\n\r\n").unwrap();
        let reply = read_reply(&mut c, false);
        assert_eq!(reply.status, 403);
        assert!(!reply.head.contains("content-length: 0"));
        // The next response follows at once, so no body bytes came between.
        c.write_all(GET).unwrap();
        assert_eq!(read_reply(&mut c, true).status, 403);
    });
}

#[test]
fn bad_requests_are_refused() {
    let limits = Limits {
        max_body: 100,
        ..Limits::default()
    };
    on_both(10, limits, |r| {
        assert_refused(r, b"nonsense\r\n\r\n", 400, "BadRequest");
        let long = format!("GET / HTTP/1.1\r\nHost: h\r\nX: {}", "a".repeat(200_000));
        assert_refused(r, long.as_bytes(), 431, "RequestHeaderSectionTooLarge");
        let chunked =
            b"PUT /b/k HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
        assert_refused(r, chunked, 501, "NotImplemented");
        let big = format!(
            "PUT /b/k HTTP/1.1\r\nHost: h\r\nContent-Length: 101\r\n\r\n{}",
            "x".repeat(101)
        );
        assert_refused(r, big.as_bytes(), 413, "EntityTooLarge");
    });
}

#[test]
fn expect_continue() {
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        c.write_all(
            b"PUT /b HTTP/1.1\r\nHost: h\r\nContent-Length: 2\r\nExpect: 100-continue\r\n\r\n",
        )
        .unwrap();
        let mut b = [0; 25];
        c.read_exact(&mut b).unwrap();
        assert_eq!(&b, b"HTTP/1.1 100 Continue\r\n\r\n");
        c.write_all(b"hi").unwrap();
        assert_eq!(read_reply(&mut c, true).status, 403);
    });
}

#[test]
fn client_disconnect_midway() {
    on_both(10, Limits::default(), |r| {
        for _ in 0..100 {
            connect(r).write_all(&GET[..12]).unwrap();
        }
        // Earlier connections may still be closing, so allow a few refusals.
        let served = (0..50).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            let mut c = connect(r);
            c.write_all(GET).unwrap();
            read_reply(&mut c, true).status == 403
        });
        assert!(served);
    });
}

#[test]
fn slow_header_times_out() {
    let limits = Limits {
        header_timeout: Duration::from_millis(200),
        ..Limits::default()
    };
    on_both(10, limits, |r| {
        let mut c = connect(r);
        let start = Instant::now();
        // Each byte arrives in time, but the whole header would take 1.4 s.
        let refused = GET.iter().any(|b| {
            std::thread::sleep(Duration::from_millis(50));
            c.write_all(&[*b]).is_err()
        });
        assert!(refused && start.elapsed() < Duration::from_secs(1));
    });
}

#[test]
fn idle_and_stalled_body_time_out() {
    let limits = Limits {
        idle_timeout: Duration::from_millis(200),
        ..Limits::default()
    };
    on_both(10, limits, |r| {
        let start = Instant::now();
        let mut idle = connect(r);
        assert_closed(&mut idle);
        let mut used = connect(r);
        used.write_all(GET).unwrap();
        read_reply(&mut used, true);
        assert_closed(&mut used);
        let mut stalled = connect(r);
        stalled
            .write_all(b"PUT /b HTTP/1.1\r\nHost: h\r\nContent-Length: 9\r\n\r\nx")
            .unwrap();
        assert_closed(&mut stalled);
        assert!(start.elapsed() < Duration::from_secs(3));
    });
}

#[test]
fn over_limit_gets_503() {
    on_both(1, Limits::default(), |r| {
        let mut first = connect(r);
        first.write_all(GET).unwrap();
        read_reply(&mut first, true);
        assert_refused(r, GET, 503, "SlowDown");
    });
}

#[test]
fn shutdown_closes_idle_connections() {
    for io in [IoMode::Uring, IoMode::Epoll] {
        let r = start(io, 10, Limits::default());
        let mut c = connect(&r);
        c.write_all(GET).unwrap();
        read_reply(&mut c, true);
        let start = Instant::now();
        r.shutdown.trigger();
        assert_closed(&mut c);
        assert!(r.server.join(Duration::from_secs(5)));
        assert!(start.elapsed() < Duration::from_secs(1));
    }
}

#[test]
fn pipelining_flood_does_not_starve_others() {
    on_both(10, Limits::default(), |r| {
        let stop = Arc::new(AtomicBool::new(false));
        let mut sender = connect(r);
        let mut receiver = sender.try_clone().unwrap();
        let flood = {
            let stop = stop.clone();
            let batch = GET.repeat(2000);
            std::thread::spawn(move || {
                let until = Instant::now() + Duration::from_secs(4);
                while !stop.load(Ordering::Relaxed) && Instant::now() < until {
                    if sender.write_all(&batch).is_err() {
                        break;
                    }
                }
                // Drops the backlog instead of waiting for all its answers.
                let _ = sender.shutdown(std::net::Shutdown::Both);
            })
        };
        let drain = std::thread::spawn(move || {
            let mut buf = vec![0; 1 << 20];
            while receiver.read(&mut buf).is_ok_and(|n| n > 0) {}
        });
        std::thread::sleep(Duration::from_millis(300));
        let start = Instant::now();
        for _ in 0..5 {
            let mut c = connect(r);
            c.write_all(GET).unwrap();
            assert_eq!(read_reply(&mut c, true).status, 403);
        }
        let took = start.elapsed();
        stop.store(true, Ordering::Relaxed);
        flood.join().unwrap();
        drain.join().unwrap();
        assert!(took < Duration::from_secs(1), "waited {took:?}");
    });
}
