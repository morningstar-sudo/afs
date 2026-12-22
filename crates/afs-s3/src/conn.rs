//! The keep-alive loop of one connection.

use std::pin::pin;
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use afs_http::{Head, MAX_HEAD, ParseError, parse_head, write_head};
use afs_io::{
    AsyncRead, AsyncReadExt, AsyncWrite, BufResult, Conn, FilePipe, IntoInner, IoBuf, Stopping,
    TcpStream, timeout_at, unsent_bytes,
};
use futures_lite::future::{or, yield_now, zip};

use crate::body::Body;
use crate::error::S3Error;
use crate::{Content, Response, Worker, respond_error};

const READ_SIZE: usize = 8 * 1024;
/// How long a refused client may keep sending before we hang up on it.
const LINGER: Duration = Duration::from_secs(1);
/// Reads and writes a connection may do before others get a turn.
const TURN: u32 = 16;
/// Content is sent in pieces of this size.
const PIECE: usize = 256 * 1024;
/// From this size on, setting up a pipe pays off.
const PIPE_MIN: u64 = 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Time for a whole request head, counted from its first byte.
    pub header_timeout: Duration,
    /// Time between requests, and for each piece of a request or response body.
    pub idle_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            header_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(60),
        }
    }
}

/// Serves requests until the client leaves, breaks the rules or takes too
/// long, or the server stops.
pub async fn serve_conn(worker: Rc<Worker>, conn: Conn, limits: Limits) {
    let mut session = Session {
        stream: conn.stream,
        stopping: conn.stopping,
        limits,
        input: Vec::new(),
        output: Vec::new(),
        spare: Vec::new(),
        ops: 0,
        broken: false,
    };
    let outcome = if conn.over_limit {
        Err(End::Refuse(S3Error::SLOW_DOWN))
    } else {
        session.serve(&worker).await
    };
    if let Err(End::Refuse(e)) = outcome {
        let response = respond_error(e, "", now_ms());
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

pub(crate) struct Session {
    stream: TcpStream,
    stopping: Stopping,
    limits: Limits,
    /// Bytes received and not yet used. May hold several requests.
    pub input: Vec<u8>,
    output: Vec<u8>,
    /// A second buffer, to read content while the other is being sent.
    spare: Vec<u8>,
    ops: u32,
    /// Set when the client went away in the middle of a body.
    broken: bool,
}

impl Session {
    async fn serve(&mut self, worker: &Worker) -> Result<(), End> {
        let mut head_bytes = Vec::new();
        loop {
            if self.input.is_empty() && self.output.capacity() > PIECE / 4 {
                // Thousands of idle connections must not hold on to these.
                (self.output, self.spare) = (Vec::new(), Vec::new());
            }
            if self.input.is_empty() && !self.wait_for_request().await? {
                return Ok(());
            }
            let len = self.read_head().await?;
            head_bytes.clear();
            head_bytes.extend_from_slice(&self.input[..len]);
            self.input.drain(..len);
            let head = parsed(&head_bytes)?;

            let mut body = Body::new(self, &head);
            let response = worker.handle(&head, &mut body, now_ms()).await;
            let rest = body.into_rest();
            if self.broken {
                return Err(End::Hangup);
            }
            let keep_alive = head.keep_alive && rest.is_short() && !self.stopping.is_set();
            self.send(response, head.method != "HEAD", keep_alive)
                .await?;
            if !keep_alive {
                self.linger().await;
                return Ok(());
            }
            rest.skip(self).await.map_err(|_| End::Hangup)?;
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

    /// Waits for a whole request head, and returns its length.
    async fn read_head(&mut self) -> Result<usize, End> {
        const BLANK_LINE: &[u8] = b"\r\n\r\n";
        let deadline = Instant::now() + self.limits.header_timeout;
        let mut searched = 0;
        loop {
            let new = &self.input[searched..];
            let found = new.windows(BLANK_LINE.len()).position(|w| w == BLANK_LINE);
            if let Some(i) = found {
                return Ok(searched + i + BLANK_LINE.len());
            }
            if self.input.len() >= MAX_HEAD {
                return Err(End::Refuse(S3Error::HEAD_TOO_LARGE));
            }
            // The blank line may have arrived in part.
            searched = self.input.len().saturating_sub(BLANK_LINE.len() - 1);
            self.read_more(deadline).await?;
        }
    }

    /// Gets more bytes of a body into `input`.
    pub async fn receive(&mut self) -> Result<(), S3Error> {
        let deadline = Instant::now() + self.limits.idle_timeout;
        let result = self.read_more(deadline).await;
        result.map_err(|_| self.gone())
    }

    /// Appends at least one and at most `max` bytes of a body to `out`, from
    /// `input` first and then straight from the network.
    pub async fn take(&mut self, mut out: Vec<u8>, max: usize) -> Result<Vec<u8>, S3Error> {
        if !self.input.is_empty() {
            let n = self.input.len().min(max);
            out.extend_from_slice(&self.input[..n]);
            self.input.drain(..n);
            return Ok(out);
        }
        self.take_turn().await;
        out.reserve(max);
        let (from, deadline) = (out.len(), Instant::now() + self.limits.idle_timeout);
        let read = self.stream.read(out.slice(from..from + max));
        match timeout_at(deadline, read).await {
            Ok(BufResult(Ok(1..), part)) => Ok(part.into_inner()),
            _ => Err(self.gone()),
        }
    }

    pub async fn send_continue(&mut self) -> Result<(), S3Error> {
        self.output.clear();
        self.output
            .extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
        let result = self.flush().await;
        result.map_err(|_| self.gone())
    }

    fn gone(&mut self) -> S3Error {
        self.broken = true;
        S3Error::INCOMPLETE_BODY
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
        mut response: Response,
        with_body: bool,
        keep_alive: bool,
    ) -> Result<(), End> {
        // The first piece is read before the head is written, as an error can
        // only be reported until then.
        let mut first = std::mem::take(&mut self.spare);
        first.clear();
        if let Content::Object { object, start, len } = &response.content
            && with_body
        {
            let n = (*len).min(PIECE as u64) as usize;
            first = match object.read(*start, n, first).await {
                Ok(first) => first,
                Err(e) => {
                    response = respond_error(e.into(), "", now_ms());
                    Vec::new()
                }
            };
        }
        let headers: Vec<_> = response
            .headers
            .iter()
            .map(|(name, value)| (&**name, value.as_str()))
            .collect();
        let len = response.content.len();
        self.output.clear();
        write_head(&mut self.output, response.status, &headers, len, keep_alive);
        if !with_body {
            return self.flush().await;
        }
        let (object, start) = match &response.content {
            Content::Bytes(bytes) => {
                self.output.extend_from_slice(bytes);
                return self.flush().await;
            }
            Content::Object { object, start, .. } => (object, *start),
        };

        let mut sent = first.len() as u64;
        if first.len() <= PIECE / 4 {
            // One packet more or less matters more here than a copy.
            self.output.extend_from_slice(&first);
            self.spare = first;
            return self.flush().await;
        }
        if len >= PIPE_MIN
            && let Ok(Some(mut pipe)) = FilePipe::new().await
        {
            self.flush().await?;
            self.output = first;
            self.flush().await?;
            while sent < len {
                let at = start + sent;
                let piece = object.piece(at).await.map_err(cannot_read)?;
                let max = (len - sent).min(piece.len);
                let filled = pipe.fill(&piece.file, piece.offset, max).await;
                let mut left = filled.map_err(|e| cannot_read(e.into()))?;
                sent += left as u64;
                while left > 0 {
                    self.take_turn().await;
                    let drain = pipe.drain(left, &self.stream);
                    let done = until_stalled(&self.stream, self.limits.idle_timeout, drain).await;
                    left -= done?.map_err(|_| End::Hangup)?;
                }
            }
            return Ok(());
        }
        self.flush().await?;
        let mut piece = first;
        let mut spare = std::mem::take(&mut self.output);
        loop {
            self.take_turn().await;
            spare.clear();
            let n = (len - sent).min(PIECE as u64) as usize;
            let (next, written) = zip(
                object.read(start + sent, n, spare),
                write_all(&self.stream, piece, self.limits.idle_timeout),
            )
            .await;
            spare = written?;
            piece = next.map_err(cannot_read)?;
            sent += n as u64;
            if n == 0 {
                self.output = piece;
                self.spare = spare;
                return Ok(());
            }
        }
    }

    async fn flush(&mut self) -> Result<(), End> {
        self.take_turn().await;
        let buf = std::mem::take(&mut self.output);
        self.output = write_all(&self.stream, buf, self.limits.idle_timeout).await?;
        Ok(())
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

/// Waits for something to be sent, as long as the client takes what we sent
/// before. A write alone does not tell, since it can wait until a third of a
/// large buffer in the kernel is free.
async fn until_stalled<F: Future>(
    stream: &TcpStream,
    idle_timeout: Duration,
    write: F,
) -> Result<F::Output, End> {
    let mut write = pin!(write);
    let mut unsent = unsent_bytes(stream).map_err(|_| End::Hangup)?;
    loop {
        let deadline = Instant::now() + idle_timeout;
        if let Ok(done) = timeout_at(deadline, write.as_mut()).await {
            return Ok(done);
        }
        let now = unsent_bytes(stream).map_err(|_| End::Hangup)?;
        // More is progress, too: the write has put a part of its data there.
        if now == unsent {
            return Err(End::Hangup);
        }
        unsent = now;
    }
}

/// Sends all of a buffer and gives it back. However slow the client is, it is
/// not cut off as long as it keeps taking something.
async fn write_all(
    stream: &TcpStream,
    mut buf: Vec<u8>,
    idle_timeout: Duration,
) -> Result<Vec<u8>, End> {
    let mut sent = 0;
    while sent < buf.len() {
        let mut to = stream;
        let write = to.write(buf.slice(sent..));
        let BufResult(n, rest) = until_stalled(stream, idle_timeout, write).await?;
        buf = rest.into_inner();
        match n {
            Ok(n @ 1..) => sent += n,
            _ => return Err(End::Hangup),
        }
    }
    Ok(buf)
}

/// It is too late to tell the client in any other way than by hanging up.
fn cannot_read(e: afs_store::Error) -> End {
    eprintln!("afs: cannot read an object: {e}");
    End::Hangup
}

fn parsed(bytes: &[u8]) -> Result<Head<'_>, End> {
    match parse_head(bytes) {
        Ok(Some((head, len))) if len == bytes.len() => Ok(head),
        Err(ParseError::TooLarge) => Err(End::Refuse(S3Error::HEAD_TOO_LARGE)),
        // Ended early or not at all: the parser saw the lines differently.
        _ => Err(End::Refuse(S3Error::MALFORMED_HTTP)),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
