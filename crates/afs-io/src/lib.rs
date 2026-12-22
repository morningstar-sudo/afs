//! Thread-per-core TCP server on io_uring, or epoll where that is blocked.
//!
//! Every worker is one thread pinned to one core. It owns its runtime, its
//! listener and its connections, and the kernel spreads new connections over
//! the listeners (`SO_REUSEPORT`).
#![deny(unsafe_code)]

mod file_pipe;
mod unsent;

use std::cell::Cell;
use std::collections::HashSet;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use compio::driver::{DriverType, ProactorBuilder};
use compio::net::{TcpListener, TcpSocket};
use compio::runtime::{Runtime, RuntimeBuilder};
use event_listener::{Event, Listener};
use futures_lite::future::or;

pub use compio::buf::{BufResult, IntoInner, IoBuf, IoBufMut};
pub use compio::fs::{File, OpenOptions};
pub use compio::io::{
    AsyncRead, AsyncReadAt, AsyncReadAtExt, AsyncReadExt, AsyncWrite, AsyncWriteAt,
    AsyncWriteAtExt, AsyncWriteExt,
};
pub use compio::net::TcpStream;
pub use compio::runtime::{spawn, spawn_blocking};
pub use compio::time::{sleep, timeout_at};
pub use file_pipe::FilePipe;
pub use unsent::unsent_bytes;

const BACKLOG: i32 = 1024;
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
const ACCEPT_LOG_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoMode {
    /// io_uring where the kernel allows it, epoll otherwise.
    Auto,
    Uring,
    Epoll,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    IoUring,
    Epoll,
}

impl fmt::Display for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Backend::IoUring => "io_uring",
            Backend::Epoll => "epoll",
        })
    }
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub addr: SocketAddr,
    pub workers: usize,
    pub io: IoMode,
    pub max_conns_per_worker: usize,
}

pub struct Conn {
    pub stream: TcpStream,
    /// The worker is full: the handler should refuse and close.
    pub over_limit: bool,
    /// Set when the server is stopping. Finish the request at hand and close.
    pub stopping: Stopping,
}

/// The shutdown signal as seen inside one worker. Unlike [`Shutdown`], waiting
/// on it takes no lock that other cores use.
#[derive(Clone, Default)]
pub struct Stopping(Rc<StoppingState>);

#[derive(Default)]
struct StoppingState {
    set: Cell<bool>,
    event: Event,
}

impl Stopping {
    pub fn is_set(&self) -> bool {
        self.0.set.get()
    }

    pub async fn wait(&self) {
        while !self.is_set() {
            self.0.event.listen().await;
        }
    }

    fn set(&self) {
        self.0.set.set(true);
        self.0.event.notify(usize::MAX);
    }
}

/// Tells every worker to stop. Can be triggered from any thread.
#[derive(Clone, Default)]
pub struct Shutdown(Arc<ShutdownState>);

#[derive(Default)]
struct ShutdownState {
    triggered: AtomicBool,
    event: Event,
}

impl Shutdown {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn trigger(&self) {
        self.0.triggered.store(true, Ordering::SeqCst);
        self.0.event.notify(usize::MAX);
    }

    pub fn is_triggered(&self) -> bool {
        self.0.triggered.load(Ordering::SeqCst)
    }

    /// Like [`Shutdown::wait`], for a thread without a runtime.
    pub fn wait_blocking(&self) {
        while !self.is_triggered() {
            let listener = self.0.event.listen();
            if !self.is_triggered() {
                listener.wait();
            }
        }
    }

    pub async fn wait(&self) {
        while !self.is_triggered() {
            let listener = self.0.event.listen();
            // It may have been triggered just before we began to listen.
            if !self.is_triggered() {
                listener.await;
            }
        }
    }
}

pub struct Server {
    addr: SocketAddr,
    backend: Backend,
    workers: Vec<thread::JoinHandle<()>>,
    finished: mpsc::Receiver<()>,
}

impl Server {
    /// Starts a server whose workers have no state of their own.
    pub fn start<F, Fut>(cfg: ServerConfig, shutdown: Shutdown, handler: F) -> io::Result<Server>
    where
        F: Fn(Conn) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        Self::start_with(cfg, shutdown, move |_| Ok(handler.clone()))
    }

    /// Starts the workers, and returns once all of them are listening. Each
    /// worker calls `init` with its number, on its own thread and inside its
    /// runtime, to make the handler for its connections.
    ///
    /// If a worker dies later on, it triggers `shutdown` and [`Server::join`]
    /// returns `false`: running on with fewer workers would go unnoticed.
    pub fn start_with<I, F, Fut>(
        cfg: ServerConfig,
        shutdown: Shutdown,
        init: I,
    ) -> io::Result<Server>
    where
        I: Fn(usize) -> io::Result<F> + Clone + Send + 'static,
        F: Fn(Conn) -> Fut + Clone + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        // With SO_REUSEPORT a second server would start without an error and
        // take half of our clients. Without it, this bind fails.
        check_free(cfg.addr)?;
        let cores = core_affinity::get_core_ids().unwrap_or_default();
        let pin = cfg.workers <= cores.len();
        let (finished_tx, finished) = mpsc::channel();
        let mut server = Server {
            addr: cfg.addr,
            backend: Backend::Epoll,
            workers: Vec::with_capacity(cfg.workers),
            finished,
        };
        let pinned = cores.iter().filter(|_| pin).map(|c| Some(c.id));
        let slots = pinned.chain(std::iter::repeat(None));
        for (i, core) in slots.take(cfg.workers).enumerate() {
            let worker = Worker {
                // Port 0 becomes a real port once the first worker is bound.
                addr: server.addr,
                io: cfg.io,
                core,
                max_conns: cfg.max_conns_per_worker,
                shutdown: shutdown.clone(),
            };
            let init = init.clone();
            let (ready_tx, ready) = mpsc::channel();
            let finished_tx = finished_tx.clone();
            let started = thread::Builder::new()
                .name(format!("afs-w{i}"))
                .spawn(move || {
                    let _watch = DeathWatch(worker.shutdown.clone());
                    worker.run(ready_tx, || init(i));
                    let _ = finished_tx.send(());
                })
                .and_then(|thread| {
                    server.workers.push(thread);
                    ready
                        .recv()
                        .unwrap_or_else(|_| Err(io::Error::other("worker died while starting")))
                });
            match started {
                Ok((addr, backend)) => (server.addr, server.backend) = (addr, backend),
                Err(e) => {
                    shutdown.trigger();
                    return Err(e);
                }
            }
        }
        Ok(server)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn backend(&self) -> Backend {
        self.backend
    }

    /// Waits for the workers after [`Shutdown::trigger`]. Returns `false` if
    /// connections were still open after `grace`; their threads keep running.
    pub fn join(self, grace: Duration) -> bool {
        let deadline = Instant::now() + grace;
        for _ in &self.workers {
            let left = deadline.saturating_duration_since(Instant::now());
            if self.finished.recv_timeout(left).is_err() {
                return false;
            }
        }
        self.workers.into_iter().all(|w| w.join().is_ok())
    }
}

type Ready = io::Result<(SocketAddr, Backend)>;

/// Stops the server when a worker ends before it was told to.
struct DeathWatch(Shutdown);

impl Drop for DeathWatch {
    fn drop(&mut self) {
        if !self.0.is_triggered() {
            eprintln!("afs: worker died, stopping");
            self.0.trigger();
        }
    }
}

struct Worker {
    addr: SocketAddr,
    io: IoMode,
    core: Option<usize>,
    max_conns: usize,
    shutdown: Shutdown,
}

impl Worker {
    fn run<F, Fut>(&self, ready: mpsc::Sender<Ready>, init: impl FnOnce() -> io::Result<F>)
    where
        F: Fn(Conn) -> Fut + Clone + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let runtime = match self.build_runtime() {
            Ok(r) => r,
            Err(e) => {
                let _ = ready.send(Err(e));
                return;
            }
        };
        let backend = match runtime.driver_type() {
            DriverType::IoUring => Backend::IoUring,
            _ => Backend::Epoll,
        };
        runtime.block_on(async {
            let started = async {
                let handler = init()?;
                let listener = listen(self.addr).await?;
                let addr = listener.local_addr()?;
                Ok((handler, listener, addr))
            };
            match started.await {
                Ok((handler, listener, addr)) => {
                    let _ = ready.send(Ok((addr, backend)));
                    self.accept_loop(listener, handler).await;
                }
                Err(e) => {
                    let _ = ready.send(Err(e));
                }
            }
        });
    }

    fn build_runtime(&self) -> io::Result<Runtime> {
        let mut proactor = ProactorBuilder::new();
        match self.io {
            IoMode::Auto => {}
            IoMode::Uring => {
                proactor.driver_type(DriverType::IoUring);
            }
            IoMode::Epoll => {
                proactor.driver_type(DriverType::Poll);
            }
        }
        let mut builder = RuntimeBuilder::new();
        builder.with_proactor(proactor);
        if let Some(core) = self.core {
            builder.thread_affinity(HashSet::from([core]));
        }
        builder.build()
    }

    /// Accepts until shutdown, then waits for the open connections to end.
    async fn accept_loop<F, Fut>(&self, listener: TcpListener, handler: F)
    where
        F: Fn(Conn) -> Fut + Clone + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let open = Rc::new(OpenConns::default());
        let stopping = Stopping::default();
        let accept = async {
            let mut logged: Option<Instant> = None;
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => self.spawn_conn(stream, &handler, &open, &stopping),
                    // Out of file descriptors, most likely. Retrying at once
                    // would spin without freeing any.
                    Err(e) => {
                        if logged.is_none_or(|t| t.elapsed() > ACCEPT_LOG_INTERVAL) {
                            eprintln!("afs: cannot accept connections: {e}");
                            logged = Some(Instant::now());
                        }
                        compio::time::sleep(ACCEPT_RETRY).await;
                    }
                }
            }
        };
        or(accept, self.shutdown.wait()).await;
        drop(listener);
        stopping.set();
        open.wait_until_none().await;
    }

    fn spawn_conn<F, Fut>(
        &self,
        stream: TcpStream,
        handler: &F,
        open: &Rc<OpenConns>,
        stopping: &Stopping,
    ) where
        F: Fn(Conn) -> Fut + Clone + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let count = open.count.get();
        // Refusals take a moment too. Past twice the limit, just hang up.
        if count >= self.max_conns.saturating_mul(2) {
            return;
        }
        let _ = stream.set_nodelay(true);
        let place = OpenConns::enter(open);
        let handler = handler.clone();
        let conn = Conn {
            stream,
            over_limit: count >= self.max_conns,
            stopping: stopping.clone(),
        };
        // The runtime catches a panic in here, and `place` is still dropped.
        compio::runtime::spawn(async move {
            let _place = place;
            handler(conn).await;
        })
        .detach();
    }
}

/// Fails if another server uses the address. This does not listen on it: a
/// client could connect, and would lose its connection right away.
fn check_free(addr: SocketAddr) -> io::Result<()> {
    use rustix::net::{AddressFamily, SocketFlags, SocketType, bind, socket_with, sockopt};
    let family = match addr {
        SocketAddr::V4(_) => AddressFamily::INET,
        SocketAddr::V6(_) => AddressFamily::INET6,
    };
    let socket = socket_with(family, SocketType::STREAM, SocketFlags::CLOEXEC, None)?;
    // Old connections that are still closing do not count.
    sockopt::set_socket_reuseaddr(&socket, true)?;
    Ok(bind(&socket, &addr)?)
}

async fn listen(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = match addr {
        SocketAddr::V4(_) => TcpSocket::new_v4().await?,
        SocketAddr::V6(_) => TcpSocket::new_v6().await?,
    };
    socket.set_reuseaddr(true)?;
    socket.set_reuseport(true)?;
    socket.bind(addr).await?;
    socket.listen(BACKLOG).await
}

#[derive(Default)]
struct OpenConns {
    count: Cell<usize>,
    empty: Event,
}

struct Place(Rc<OpenConns>);

impl OpenConns {
    fn enter(this: &Rc<Self>) -> Place {
        this.count.set(this.count.get() + 1);
        Place(this.clone())
    }

    async fn wait_until_none(&self) {
        while self.count.get() > 0 {
            self.empty.listen().await;
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let left = self.0.count.get() - 1;
        self.0.count.set(left);
        if left == 0 {
            self.0.empty.notify(usize::MAX);
        }
    }
}

/// Runs one future on a runtime of its own. For tools and tests.
pub fn block_on<F: Future>(future: F) -> F::Output {
    Runtime::new().expect("a runtime").block_on(future)
}
