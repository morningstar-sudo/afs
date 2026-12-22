use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream as Client};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use afs_io::*;

const MODES: [IoMode; 2] = [IoMode::Uring, IoMode::Epoll];

fn config(io: IoMode, workers: usize, max: usize) -> ServerConfig {
    ServerConfig {
        addr: "127.0.0.1:0".parse().unwrap(),
        workers,
        io,
        max_conns_per_worker: max,
    }
}

async fn echo(mut conn: Conn) {
    let mut buf = Vec::with_capacity(16 * 1024);
    loop {
        buf.clear();
        let BufResult(n, b) = conn.stream.read(buf).await;
        if n.unwrap_or(0) == 0 {
            return;
        }
        let BufResult(done, b) = conn.stream.write_all(b).await;
        if done.is_err() {
            return;
        }
        buf = b;
    }
}

fn connect(addr: SocketAddr) -> Client {
    let c = Client::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c
}

fn round_trip(c: &mut Client, data: &[u8]) {
    c.write_all(data).unwrap();
    let mut got = vec![0; data.len()];
    c.read_exact(&mut got).unwrap();
    assert!(got == data);
}

#[test]
fn echoes_on_every_worker() {
    for io in MODES {
        let seen = Arc::new(Mutex::new(HashSet::new()));
        let shutdown = Shutdown::new();
        let handler = {
            let seen = seen.clone();
            move |conn| {
                let name = std::thread::current().name().unwrap().to_owned();
                seen.lock().unwrap().insert(name);
                echo(conn)
            }
        };
        let server = Server::start(config(io, 4, 1000), shutdown.clone(), handler).unwrap();
        let addr = server.local_addr();
        std::thread::scope(|s| {
            for i in 0..200u32 {
                s.spawn(move || {
                    let data: Vec<u8> = (0..65536).map(|j| ((i * 31 + j) % 251) as u8).collect();
                    round_trip(&mut connect(addr), &data);
                });
            }
        });
        assert_eq!(seen.lock().unwrap().len(), 4, "{io:?}");
        shutdown.trigger();
        assert!(server.join(Duration::from_secs(5)));
    }
}

#[test]
fn backend_matches_mode() {
    for (io, want) in [
        (IoMode::Uring, Backend::IoUring),
        (IoMode::Epoll, Backend::Epoll),
    ] {
        let shutdown = Shutdown::new();
        let server = Server::start(config(io, 1, 10), shutdown.clone(), echo).unwrap();
        assert_eq!(server.backend(), want);
        shutdown.trigger();
        assert!(server.join(Duration::from_secs(5)));
    }
    assert_eq!(Backend::IoUring.to_string(), "io_uring");
    assert_eq!(Backend::Epoll.to_string(), "epoll");
}

#[test]
fn over_limit_is_flagged() {
    for io in MODES {
        let shutdown = Shutdown::new();
        let handler = |mut conn: Conn| async move {
            let flag = if conn.over_limit { "over" } else { "fine" };
            let _ = conn.stream.write_all(flag).await;
            if !conn.over_limit {
                echo(conn).await;
            }
        };
        let server = Server::start(config(io, 1, 2), shutdown.clone(), handler).unwrap();
        let hello = || {
            let mut c = connect(server.local_addr());
            let mut b = [0; 4];
            c.read_exact(&mut b).unwrap();
            (c, String::from_utf8(b.to_vec()).unwrap())
        };
        let (a, b, c) = (hello(), hello(), hello());
        assert_eq!([&a.1, &b.1, &c.1], ["fine", "fine", "over"], "{io:?}");
        // A closed connection gives its place back.
        drop(a);
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(hello().1, "fine");
        drop((b, c));
        shutdown.trigger();
        assert!(server.join(Duration::from_secs(5)));
    }
}

#[test]
fn shutdown_drains() {
    for io in MODES {
        let shutdown = Shutdown::new();
        let server = Server::start(config(io, 2, 10), shutdown.clone(), echo).unwrap();
        let addr = server.local_addr();
        let mut open = connect(addr);
        round_trip(&mut open, b"before");
        let start = Instant::now();
        shutdown.trigger();
        std::thread::sleep(Duration::from_millis(200));
        round_trip(&mut open, b"after");
        assert!(Client::connect(addr).is_err(), "{io:?}");
        drop(open);
        assert!(server.join(Duration::from_secs(5)));
        assert!(start.elapsed() < Duration::from_secs(5));
    }
}

#[test]
fn shutdown_times_out() {
    for io in MODES {
        let shutdown = Shutdown::new();
        let handler = |conn: Conn| async move {
            let _keep = conn;
            std::future::pending::<()>().await;
        };
        let server = Server::start(config(io, 1, 10), shutdown.clone(), handler).unwrap();
        let _open = connect(server.local_addr());
        std::thread::sleep(Duration::from_millis(100));
        let start = Instant::now();
        shutdown.trigger();
        assert!(!server.join(Duration::from_millis(200)));
        assert!(start.elapsed() < Duration::from_secs(2));
    }
}

#[test]
fn panic_in_handler_is_contained() {
    for io in MODES {
        let shutdown = Shutdown::new();
        let handler = |mut conn: Conn| async move {
            let BufResult(n, b) = conn.stream.read(Vec::with_capacity(4)).await;
            assert!(n.unwrap() == 4 && b != b"boom", "expected test panic");
            let _ = conn.stream.write_all(b).await;
        };
        let server = Server::start(config(io, 1, 1), shutdown.clone(), handler).unwrap();
        let mut c = connect(server.local_addr());
        c.write_all(b"boom").unwrap();
        assert_eq!(c.read(&mut [0; 1]).unwrap_or(0), 0);
        // The limit is 1, so this also proves the panic gave its place back.
        round_trip(&mut connect(server.local_addr()), b"fine");
        shutdown.trigger();
        assert!(server.join(Duration::from_secs(5)));
    }
}

#[test]
fn panic_before_first_await_is_contained() {
    let shutdown = Shutdown::new();
    let calls = Arc::new(Mutex::new(0));
    let handler = move |conn: Conn| {
        *calls.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        assert!(*calls.lock().unwrap() > 1, "expected test panic");
        echo(conn)
    };
    let cfg = config(IoMode::Auto, 1, 1);
    let server = Server::start(cfg, shutdown.clone(), handler).unwrap();
    let mut c = connect(server.local_addr());
    assert_eq!(c.read(&mut [0; 1]).unwrap_or(0), 0);
    round_trip(&mut connect(server.local_addr()), b"fine");
    shutdown.trigger();
    assert!(server.join(Duration::from_secs(5)));
}

#[test]
fn address_in_use_is_an_error() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut cfg = config(IoMode::Auto, 1, 1);
    cfg.addr = taken.local_addr().unwrap();
    assert!(Server::start(cfg, Shutdown::new(), echo).is_err());
}

#[test]
fn second_server_on_the_port_is_refused() {
    let shutdown = Shutdown::new();
    let cfg = config(IoMode::Auto, 2, 1);
    let server = Server::start(cfg.clone(), shutdown.clone(), echo).unwrap();
    let again = ServerConfig {
        addr: server.local_addr(),
        ..cfg
    };
    let err = Server::start(again, Shutdown::new(), echo).err().unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
    shutdown.trigger();
    assert!(server.join(Duration::from_secs(5)));
}

#[test]
fn init_runs_once_per_worker() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let shutdown = Shutdown::new();
    let init = {
        let seen = seen.clone();
        move |i: usize| {
            let name = std::thread::current().name().unwrap().to_owned();
            seen.lock().unwrap().push((i, name));
            // Not `Send`, and needs the runtime: state of one worker.
            let state = std::rc::Rc::new(i);
            spawn(async {}).detach();
            Ok(move |conn: Conn| {
                let _state = state.clone();
                echo(conn)
            })
        }
    };
    let server = Server::start_with(config(IoMode::Auto, 3, 10), shutdown.clone(), init).unwrap();
    round_trip(&mut connect(server.local_addr()), b"hello");
    let want: Vec<_> = (0..3).map(|i| (i, format!("afs-w{i}"))).collect();
    assert_eq!(*seen.lock().unwrap(), want);
    shutdown.trigger();
    assert!(server.join(Duration::from_secs(5)));
}

#[test]
fn failing_init_fails_the_start() {
    let init = |i| match i {
        1 => Err(std::io::Error::other("no luck")),
        _ => Ok(echo),
    };
    let start = Server::start_with(config(IoMode::Auto, 3, 10), Shutdown::new(), init);
    assert_eq!(start.err().unwrap().to_string(), "no luck");
}

/// Cloning the handler happens in the worker itself, not in a connection.
struct Bomb;

impl Clone for Bomb {
    fn clone(&self) -> Self {
        panic!("expected test panic")
    }
}

#[test]
fn dead_worker_stops_the_server() {
    let shutdown = Shutdown::new();
    let init = |_| {
        let bomb = Bomb;
        Ok(move |conn: Conn| {
            let _ = &bomb;
            echo(conn)
        })
    };
    let server = Server::start_with(config(IoMode::Auto, 2, 10), shutdown.clone(), init).unwrap();
    let _c = connect(server.local_addr());
    shutdown.wait_blocking(); // nobody triggered it but the server
    assert!(!server.join(Duration::from_secs(5)));
}
