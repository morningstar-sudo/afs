//! How connections behave, whatever the requests are about.

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use afs_io::IoMode;
use afs_s3::Limits;
use common::*;

const GET: &[u8] = b"GET /b HTTP/1.1\r\nHost: h\r\n\r\n";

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
    assert!(reply.head.contains("connection: close"), "{}", reply.head);
    reply.assert_error(status, code);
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
        assert!(reply.text().contains("<Resource>/b</Resource>"));
    });
}

#[test]
fn pipelined() {
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        let put = "PUT /one HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhello";
        c.write_all(&[put.as_bytes(), GET, &GET[..9]].concat())
            .unwrap();
        assert!(read_reply(&mut c, true).text().contains("/one<"));
        assert!(read_reply(&mut c, true).text().contains("/b<"));
        c.write_all(&GET[9..]).unwrap();
        assert!(read_reply(&mut c, true).text().contains("/b<"));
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
    on_both(10, Limits::default(), |r| {
        assert_refused(r, b"nonsense\r\n\r\n", 400, "BadRequest");
        let long = format!("GET / HTTP/1.1\r\nHost: h\r\nX: {}", "a".repeat(200_000));
        assert_refused(r, long.as_bytes(), 431, "RequestHeaderSectionTooLarge");
        // Some parsers would end the head at the bare line feeds.
        let smuggled = b"GET / HTTP/1.1\nHost: h\n\nGET / HTTP/1.1\r\nHost: h\r\n\r\n";
        assert_refused(r, smuggled, 400, "BadRequest");
    });
}

#[test]
fn unsigned_bodies_are_not_read() {
    on_both(10, Limits::default(), |r| {
        // Not a byte of the body was sent, and the answer comes all the same.
        for framing in ["Content-Length: 100000000", "Transfer-Encoding: chunked"] {
            let raw = format!("PUT /b/k HTTP/1.1\r\nHost: h\r\n{framing}\r\n\r\n");
            assert_refused(r, raw.as_bytes(), 403, "AccessDenied");
        }
        let raw = b"PUT /b/k HTTP/1.1\r\nHost: h\r\nContent-Length: 2\r\n\
                    Expect: 100-continue\r\n\r\n";
        assert_refused(r, raw, 403, "AccessDenied");
    });
}

#[test]
fn expect_continue() {
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        call(&mut c, "PUT", "/bkt", &[], b"");
        let headers = [("content-length", "2"), ("expect", "100-continue")];
        let signed = sign("PUT", "/bkt/k", "", &hash(b"hi"), &headers, unix_now());
        c.write_all(signed.head.as_bytes()).unwrap();
        let mut b = [0; 25];
        c.read_exact(&mut b).unwrap();
        assert_eq!(&b, b"HTTP/1.1 100 Continue\r\n\r\n");
        c.write_all(b"hi").unwrap();
        assert_eq!(read_reply(&mut c, true).status, 200);
        assert_eq!(call(&mut c, "GET", "/bkt/k", &[], b"").body, b"hi");
    });
}

#[test]
fn upload_cut_short_changes_nothing() {
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        call(&mut c, "PUT", "/bkt", &[], b"");
        call(&mut c, "PUT", "/bkt/k", &[], b"old");
        for len in ["1000", "1000000"] {
            let headers = [("content-length", len)];
            let signed = sign(
                "PUT",
                "/bkt/k",
                "",
                "UNSIGNED-PAYLOAD",
                &headers,
                unix_now(),
            );
            let mut cut = connect(r);
            cut.write_all(signed.head.as_bytes()).unwrap();
            cut.write_all(&[b'x'; 900]).unwrap();
            drop(cut);
        }
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(call(&mut c, "GET", "/bkt/k", &[], b"").body, b"old");
        let streams = std::fs::read_dir(r.dir.path().join("blob")).unwrap();
        for stream in streams {
            let files = std::fs::read_dir(stream.unwrap().path()).unwrap();
            assert_eq!(files.count(), 0);
        }
    });
}

#[test]
fn large_objects_go_both_ways() {
    let data: Vec<u8> = (0..5_000_003u32).map(|i| (i ^ (i >> 8)) as u8).collect();
    on_both(10, Limits::default(), |r| {
        let mut c = connect(r);
        call(&mut c, "PUT", "/bkt", &[], b"");
        assert_eq!(call(&mut c, "PUT", "/bkt/k", &[], &data).status, 200);
        assert!(call(&mut c, "GET", "/bkt/k", &[], b"").body == data);
        for (from, to) in [(0, 0), (70_000, 70_000 + 262_143), (1, 5_000_002)] {
            let range = format!("bytes={from}-{to}");
            let part = call(&mut c, "GET", "/bkt/k", &[("range", &range)], b"");
            assert_eq!(part.status, 206);
            assert!(part.body == data[from..=to], "{range}");
        }
    });
}

#[test]
fn client_disconnect_midway() {
    on_both(10, Limits::default(), |r| {
        for _ in 0..100 {
            connect(r).write_all(&GET[..12]).unwrap();
        }
        // Earlier connections may still be closing, so allow a few refusals.
        // These may look like a reset, as nobody reads the request.
        let served = (0..50).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            let mut c = connect(r);
            let mut begin = *b"HTTP/1.1 ...";
            let sent = c.write_all(GET);
            sent.and_then(|()| c.read_exact(&mut begin)).is_ok() && begin.ends_with(b"403")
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
        call(&mut stalled, "PUT", "/bkt", &[], b"");
        let headers = [("content-length", "9")];
        let signed = sign(
            "PUT",
            "/bkt/k",
            "",
            "UNSIGNED-PAYLOAD",
            &headers,
            unix_now(),
        );
        stalled.write_all(signed.head.as_bytes()).unwrap();
        stalled.write_all(b"x").unwrap();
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

#[test]
fn slow_downloads_are_not_cut_off() {
    let limits = Limits {
        idle_timeout: Duration::from_millis(300),
        ..Limits::default()
    };
    let data: Vec<u8> = (0..12_000_000u32).map(|i| (i / 7) as u8).collect();
    on_both(10, limits, |r| {
        let mut c = connect(r);
        call(&mut c, "PUT", "/bkt", &[], b"");
        assert_eq!(call(&mut c, "PUT", "/bkt/k", &[], &data).status, 200);

        // Little room, so that the server cannot get rid of it all at once.
        let c = connect(r);
        rustix::net::sockopt::set_socket_recv_buffer_size(&c, 64 * 1024).unwrap();
        let get = sign("GET", "/bkt/k", "", &hash(b""), &[], unix_now());
        (&c).write_all(get.head.as_bytes()).unwrap();
        let mut got = vec![];
        let begin = Instant::now();
        while begin.elapsed() < Duration::from_millis(2500) {
            let mut piece = [0; 20_000];
            let n = (&c).read(&mut piece).unwrap();
            assert!(n > 0, "cut off after {} bytes", got.len());
            got.extend_from_slice(&piece[..n]);
            std::thread::sleep(Duration::from_millis(40));
        }
        let left = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        got.drain(..left);
        let from = got.len();
        got.resize(data.len(), 0);
        (&c).read_exact(&mut got[from..]).unwrap();
        assert!(got == data);
    });
}
