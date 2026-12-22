#![forbid(unsafe_code)]

mod config;
mod healthcheck;

use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use afs_auth::Verifier;
use afs_io::{Server, ServerConfig, Shutdown};
use afs_s3::{Limits, Service, serve_conn};
use config::Config;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;

const MAX_CONNS_PER_WORKER: usize = 4096;
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = match args[..] {
        [] => serve(),
        ["healthcheck"] => healthcheck::run(env),
        _ => Err("usage: afs [healthcheck]".into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("afs: {e}");
            ExitCode::FAILURE
        }
    }
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

fn serve() -> Result<(), Box<dyn Error>> {
    let config = Config::from_lookup(env)?;
    // Before the server is ready, so that no early signal is missed.
    let mut signals = Signals::new([SIGTERM, SIGINT])?;

    let verifier = Verifier::new(config.access_key, config.secret_key, config.region);
    let service = Arc::new(Service::new(verifier));
    let shutdown = Shutdown::new();
    let server = Server::start(
        ServerConfig {
            addr: config.addr,
            workers: config.workers,
            io: config.io,
            max_conns_per_worker: MAX_CONNS_PER_WORKER,
        },
        shutdown.clone(),
        move |conn| serve_conn(service.clone(), conn, Limits::default()),
    )
    .map_err(|e| format!("cannot start on {}: {e}", config.addr))?;
    eprintln!(
        "afs ready addr={} workers={} backend={}",
        server.local_addr(),
        config.workers,
        server.backend()
    );

    let on_signal = shutdown.clone();
    std::thread::spawn(move || {
        signals.forever().next();
        on_signal.trigger();
    });
    shutdown.wait_blocking();
    eprintln!("afs stopping");
    if server.join(SHUTDOWN_GRACE) {
        Ok(())
    } else {
        Err("a worker failed, or connections did not finish in time".into())
    }
}
