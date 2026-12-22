//! Watches the system calls of the server: whatever an answer promises has to
//! be on disk before the answer is sent, and in the right order.

#[path = "../../afs-s3/tests/common/mod.rs"]
mod common;

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::ops::Range;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use common::{call, hash, read_reply, sign, unix_now};

#[derive(Debug)]
struct Call {
    thread: String,
    text: String,
    /// Lines of the trace.
    begin: usize,
    end: usize,
}

/// Puts calls together that were interrupted by those of other threads.
fn parse(trace: &str) -> Vec<Call> {
    let mut calls: Vec<Call> = vec![];
    let mut unfinished = HashMap::new();
    for (n, line) in trace.lines().enumerate() {
        let (thread, text) = line.split_once(char::is_whitespace).unwrap();
        let text = text.trim();
        if text.starts_with("<... ") {
            if let Some(i) = unfinished.remove(thread) {
                let call: &mut Call = &mut calls[i];
                call.end = n;
            }
            continue;
        }
        let end = if text.ends_with("<unfinished ...>") {
            unfinished.insert(thread.to_owned(), calls.len());
            usize::MAX
        } else {
            n
        };
        calls.push(Call {
            thread: thread.to_owned(),
            text: text.to_owned(),
            begin: n,
            end,
        });
    }
    calls
}

/// Finds one call for each step, all of them within the lines, and each one
/// begun after the one before it had ended.
#[track_caller]
fn assert_order(calls: &[Call], lines: Range<usize>, steps: &[&[&str]]) {
    let mut at = lines.start;
    for step in steps {
        let next = calls.iter().filter(|c| {
            (at..lines.end).contains(&c.begin) && step.iter().all(|part| c.text.contains(part))
        });
        let next = next.min_by_key(|c| c.end);
        let next = next.unwrap_or_else(|| {
            let rest = calls.iter().filter(|c| (at..lines.end).contains(&c.begin));
            let rest: Vec<_> = rest.map(|c| c.text.as_str()).collect();
            panic!("no {step:?} in\n{}", rest.join("\n"))
        });
        at = next.end.saturating_add(1);
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let begin = Instant::now();
    loop {
        match TcpStream::connect(addr) {
            Ok(c) => {
                c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                return c;
            }
            Err(e) => assert!(begin.elapsed() < Duration::from_secs(20), "{e}"),
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn post(c: &mut TcpStream, path: &str, query: &str, body: &str) -> String {
    use std::io::Write;
    let len = body.len().to_string();
    let headers = [("content-length", len.as_str())];
    let hash = hash(body.as_bytes());
    let head = sign("POST", path, query, &hash, &headers, unix_now()).head;
    c.write_all(head.as_bytes()).unwrap();
    c.write_all(body.as_bytes()).unwrap();
    let reply = read_reply(c, true);
    assert_eq!(reply.status, 200, "{}", reply.text());
    reply.text().to_owned()
}

/// Whether the tests here can run.
fn has_strace() -> bool {
    let found = Command::new("strace").arg("-V").output().is_ok();
    if !found {
        assert!(std::env::var_os("CI").is_none(), "strace is missing");
        eprintln!("skipped, as there is no strace");
    }
    found
}

/// Starts a server with its calls written to `trace`.
fn start(dir: &Path, trace: &Path, settings: &[(&str, &str)]) -> (Child, TcpStream) {
    // A process that another test starts holds a copy of our listener for a
    // moment. We could connect to that instead of the server.
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    let one_at_a_time = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
    let free = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = free.local_addr().unwrap();
    drop(free);
    let server = Command::new("strace")
        .args(["-f", "-y", "-s", "40", "-e"])
        .arg("trace=listen,fdatasync,fsync,linkat,link,pwrite64,sendto,write,renameat2,unlink")
        .arg("-o")
        .arg(trace)
        .arg(env!("CARGO_BIN_EXE_afs"))
        .envs([
            ("AFS_ACCESS_KEY", "key"),
            ("AFS_SECRET_KEY", "secret"),
            // System calls through io_uring cannot be seen.
            ("AFS_IO", "epoll"),
            ("AFS_WORKERS", "1"),
        ])
        .env("AFS_ADDR", addr.to_string())
        .env("AFS_DATA", dir)
        .envs(settings.iter().copied())
        .spawn()
        .unwrap();
    drop(one_at_a_time);
    (server, connect(addr))
}

/// Ends it, and returns all of its calls.
fn stop(mut server: Child, trace: &Path) -> Vec<Call> {
    let text = std::fs::read_to_string(trace).unwrap();
    let pid = text.split_whitespace().next().unwrap();
    let killed = Command::new("kill").arg(pid).status().unwrap();
    assert!(killed.success());
    assert!(server.wait().unwrap().success());
    parse(&std::fs::read_to_string(trace).unwrap())
}

/// Even when writes do not wait for the disk, what was safe there must stay so
/// when it is moved, and so must what a newer record replaces.
#[test]
fn cleaning_syncs_before_it_deletes() {
    if !has_strace() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let trace = tempfile::NamedTempFile::new().unwrap();
    let settings = [("AFS_SYNC", "none"), ("AFS_SEGMENT_SIZE", "1MiB")];
    let (server, mut c) = start(dir.path(), trace.path(), &settings);
    assert_eq!(call(&mut c, "PUT", "/bkt", &[], b"").status, 200);
    let data = vec![1; 100_000];
    let segment = |n: u32| dir.path().join(format!("log/{n:08}.seg"));
    let begin = Instant::now();
    while segment(2).exists() || !segment(3).exists() {
        assert_eq!(call(&mut c, "PUT", "/bkt/k", &[], &data).status, 200);
        assert!(begin.elapsed() < Duration::from_secs(30), "no cleaning");
    }
    let calls = stop(server, trace.path());
    let deleted = |n: u32| {
        let name = format!("{n:08}.seg");
        let found = calls
            .iter()
            .find(|c| c.text.contains("unlink(") && c.text.contains(&name));
        found.expect("it is gone").begin
    };
    // The thread that writes the log only syncs segments that are full, so
    // look for one by the thread that deletes.
    for n in 1..=2 {
        let by = calls.iter().find(|c| c.begin == deleted(n)).unwrap();
        let synced = calls.iter().any(|c| {
            c.thread == by.thread
                && (deleted(n - 1)..deleted(n)).contains(&c.begin)
                && c.text.contains("fdatasync(")
                && c.text.contains("/log/")
        });
        assert!(synced, "segment {n}");
    }
}

#[test]
fn answers_come_after_syncs() {
    if !has_strace() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let trace = tempfile::NamedTempFile::new().unwrap();
    let (server, mut c) = start(dir.path(), trace.path(), &[]);
    let lines = |path: &Path| std::fs::read_to_string(path).unwrap().lines().count();
    let mut marks = vec![];
    let mut mark = || {
        // The answer is here before its call is written down.
        std::thread::sleep(Duration::from_millis(100));
        marks.push(lines(trace.path()));
    };
    mark();
    assert_eq!(call(&mut c, "PUT", "/bkt", &[], b"").status, 200);
    mark();
    assert_eq!(call(&mut c, "PUT", "/bkt/small", &[], b"x").status, 200);
    mark();
    let big = vec![7; 300_000];
    assert_eq!(call(&mut c, "PUT", "/bkt/big", &[], &big).status, 200);
    mark();
    let copy = [("x-amz-copy-source", "/bkt/big")];
    assert_eq!(call(&mut c, "PUT", "/bkt/copy", &copy, b"").status, 200);
    mark();
    let begun = post(&mut c, "/bkt/multi", "uploads=", "");
    let id = begun.split("UploadId>").nth(1).unwrap();
    let id = id.trim_end_matches("</");
    mark();
    let query = format!("partNumber=1&uploadId={id}");
    let body = hash(&big);
    let len = big.len().to_string();
    let headers = [("content-length", len.as_str())];
    let head = sign("PUT", "/bkt/multi", &query, &body, &headers, unix_now()).head;
    {
        use std::io::Write;
        c.write_all(head.as_bytes()).unwrap();
        c.write_all(&big).unwrap();
    }
    let reply = read_reply(&mut c, true);
    let etag = reply.header("etag").unwrap().to_owned();
    mark();
    let xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part>\
         </CompleteMultipartUpload>"
    );
    post(&mut c, "/bkt/multi", &format!("uploadId={id}"), &xml);
    mark();
    assert_eq!(call(&mut c, "DELETE", "/bkt/small", &[], b"").status, 204);
    mark();

    let calls = stop(server, trace.path());
    let log: [&[&str]; 2] = [&["pwrite64(", "/log/", ".seg"], &["fdatasync(", "/log/"]];
    let ok: &[&str] = &["HTTP/1.1 20"];
    let blob: [&[&str]; 3] = [
        &["fdatasync(", "/blob/"],
        &["linkat(", "/blob/"],
        &["fsync(", "/blob/"],
    ];
    let linked: [&[&str]; 2] = [&["link", "/blob/"], &["fsync(", "/blob/"]];
    let plain = [&log[..], &[ok]].concat();
    let with_blob = [&blob[..], &log, &[ok]].concat();
    let with_link = [&linked[..], &log, &[ok]].concat();
    let steps = [
        &plain, &plain, &with_blob, &with_link, &plain, &with_blob, &plain, &plain,
    ];
    assert_eq!(marks.len(), steps.len() + 1);
    for (lines, steps) in marks.windows(2).zip(steps) {
        assert_order(&calls, lines[0]..lines[1], steps);
    }
    // A listener that is closed again would reset the clients that found it.
    let listeners = calls.iter().filter(|c| c.text.starts_with("listen("));
    assert_eq!(listeners.count(), 1);
    // The first segment has its content on disk before it gets its name.
    assert_order(
        &calls,
        0..usize::MAX,
        &[
            &["fsync(", "/log/"],
            &["renameat2(", "/log/"],
            &["fsync(", "/log>"],
            &["pwrite64(", "/log/", ".seg"],
        ],
    );
}
