//! The keep-alive loop of one connection.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use afs_http::{BodyLen, MAX_HEAD, ParseError, parse_head, write_head};
use afs_io::{
    AsyncReadExt, AsyncWrite, AsyncWriteExt, BufResult, Conn, Stopping, TcpStream, timeout_at,
};
use futures_lite::future::{or, yield_now};

use crate::error::S3Error;
use crate::{Response, Service, respond_error};

const READ_SIZE: usize = 8 * 1024;
/// How long a refused client may keep sending before we hang up on it.
const LINGER: Duration = Duration::from_secs(1);
/// Reads and writes a connection may do before others get a turn.
const TURN: u32 = 16;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Time for a whole request head, counted from its first byte.
    pub header_timeout: Duration,
    /// Time between requests, for a request body, and for the client to take
    /// a response.
    pub idle_timeout: Duration,
    pub max_body: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            header_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(60),
            max_body: 64 * 1024,
        }
    }
}

/// Serves requests until the client leaves, breaks the rules or takes too
/// long, or the server stops.
pub async fn serve_conn(svc: Arc<Service>, conn: Conn, limits: Limits) {
    let mut session = Session {
        stream: conn.stream,
        stopping: conn.stopping,
        limits,
        input: Vec::new(),
        output: Vec::new(),
        ops: 0,
    };
    let outcome = if conn.over_limit {
        Err(End::Refuse(S3Error::SLOW_DOWN))
    } else {
        session.serve(&svc).await
    };
    if let Err(End::Refuse(e)) = outcome {
        let response = respond_error(e, "", unix_now());
        if session.send(response, true, false).await.is_ok() {
            session.linger().await;
        }
    }
}

/// Why a connection ends early.
enum End {
    /// Nothing more to say: the client is gone, or was too slow.
    Hangup,
    /// Tell the client why, then close.
    Refuse(S3Error),
}

struct Session {
    stream: TcpStream,
    stopping: Stopping,
    limits: Limits,
    /// Bytes received and not yet used. May hold several requests.
    input: Vec<u8>,
    output: Vec<u8>,
    ops: u32,
}

impl Session {
    async fn serve(&mut self, svc: &Service) -> Result<(), End> {
        loop {
            if self.input.is_empty() && !self.wait_for_request().await? {
                return Ok(());
            }
            let head_len = self.read_head().await?;
            let len = head_len + self.read_body(head_len).await?;

            let (head, _) = parsed(&self.input)?.ok_or(End::Hangup)?;
            let response = svc.handle(&head, &self.input[head_len..len], unix_now());
            let with_body = head.method != "HEAD";
            let keep_alive = head.keep_alive && !self.stopping.is_set();
            self.send(response, with_body, keep_alive).await?;
            if !keep_alive {
                self.linger().await;
                return Ok(());
            }
            self.input.drain(..len);
        }
    }

    /// Returns `false` when the server is stopping.
    async fn wait_for_request(&mut self) -> Result<bool, End> {
        let deadline = Instant::now() + self.limits.idle_timeout;
        let stopping = self.stopping.clone();
        let read = async { self.read_more(deadline).await.map(|()| true) };
        or(read, async {
            stopping.wait().await;
            Ok(false)
        })
        .await
    }

    async fn read_head(&mut self) -> Result<usize, End> {
        let deadline = Instant::now() + self.limits.header_timeout;
        loop {
            if let Some((_, len)) = parsed(&self.input)? {
                return Ok(len);
            }
            self.read_more(deadline).await?;
        }
    }

    /// Makes sure the whole body is in `input`, and returns its length.
    async fn read_body(&mut self, head_len: usize) -> Result<usize, End> {
        let (head, _) = parsed(&self.input)?.ok_or(End::Hangup)?;
        let body_len = match head.body {
            BodyLen::None => return Ok(0),
            BodyLen::Chunked => return Err(End::Refuse(S3Error::NOT_IMPLEMENTED)),
            BodyLen::Length(n) => match usize::try_from(n) {
                Ok(n) if n <= self.limits.max_body => n,
                _ => return Err(End::Refuse(S3Error::BODY_TOO_LARGE)),
            },
        };
        let expects_continue = head
            .header("expect")
            .is_some_and(|v| v.eq_ignore_ascii_case(b"100-continue"));
        let deadline = Instant::now() + self.limits.idle_timeout;
        if expects_continue && self.input.len() < head_len + body_len {
            self.output.clear();
            self.output
                .extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
            self.flush(deadline).await?;
        }
        while self.input.len() < head_len + body_len {
            self.read_more(deadline).await?;
        }
        Ok(body_len)
    }

    /// Lets other connections run now and then. On epoll, a read or write that
    /// can finish at once does so without giving up the thread, so one busy
    /// client could otherwise keep the whole worker to itself.
    async fn take_turn(&mut self) {
        self.ops = self.ops.wrapping_add(1);
        if self.ops.is_multiple_of(TURN) {
            yield_now().await;
        }
    }

    async fn read_more(&mut self, deadline: Instant) -> Result<(), End> {
        self.take_turn().await;
        let mut buf = std::mem::take(&mut self.input);
        buf.reserve(READ_SIZE);
        let read = timeout_at(deadline, self.stream.append(buf)).await;
        let BufResult(n, buf) = read.map_err(|_| End::Hangup)?;
        self.input = buf;
        match n {
            Ok(1..) => Ok(()),
            _ => Err(End::Hangup),
        }
    }

    async fn send(
        &mut self,
        response: Response,
        with_body: bool,
        keep_alive: bool,
    ) -> Result<(), End> {
        let headers: Vec<_> = response
            .headers
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let len = response.body.len() as u64;
        self.output.clear();
        write_head(&mut self.output, response.status, &headers, len, keep_alive);
        if with_body {
            self.output.extend_from_slice(&response.body);
        }
        self.flush(Instant::now() + self.limits.idle_timeout).await
    }

    async fn flush(&mut self, deadline: Instant) -> Result<(), End> {
        self.take_turn().await;
        let buf = std::mem::take(&mut self.output);
        let write = timeout_at(deadline, self.stream.write_all(buf)).await;
        let BufResult(done, buf) = write.map_err(|_| End::Hangup)?;
        self.output = buf;
        done.map_err(|_| End::Hangup)
    }

    /// Ends our side, then discards what the client still sends. Closing with
    /// unread bytes would reset the connection, and the client could lose the
    /// response it has not read yet.
    async fn linger(&mut self) {
        if self.stream.shutdown().await.is_err() {
            return;
        }
        let deadline = Instant::now() + LINGER;
        loop {
            self.input.clear();
            if self.read_more(deadline).await.is_err() {
                return;
            }
        }
    }
}

fn parsed(input: &[u8]) -> Result<Option<(afs_http::Head<'_>, usize)>, End> {
    // Bytes past the largest head belong to a body or to later requests.
    let input = &input[..input.len().min(MAX_HEAD)];
    parse_head(input).map_err(|e| {
        End::Refuse(match e {
            ParseError::TooLarge => S3Error::HEAD_TOO_LARGE,
            ParseError::Malformed => S3Error::MALFORMED_HTTP,
        })
    })
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}
