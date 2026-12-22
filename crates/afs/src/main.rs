#![forbid(unsafe_code)]

mod config;
mod healthcheck;

use std::error::Error;
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use afs_auth::Verifier;
use afs_io::{Server, ServerConfig, Shutdown};
use afs_s3::{Limits, Service, Worker, serve_conn};
use afs_store::{Options, Store};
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
        ["rebuild-index"] => rebuild_index(),
        _ => Err("usage: afs [healthcheck | rebuild-index]".into()),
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

fn store_options(config: &Config) -> Options {
    Options {
        workers: config.workers,
        sync: config.sync,
        meta_cache: config.meta_cache,
        segment_size: config.segment_size,
        ..Options::new(&config.data)
    }
}

fn open_error(config: &Config, e: afs_store::Error) -> String {
    format!("cannot open {}: {e}", config.data.display())
}

/// Makes the index anew from the log, for when it was lost or damaged.
fn rebuild_index() -> Result<(), Box<dyn Error>> {
    let config = Config::from_lookup(env)?;
    let buckets =
        Store::rebuild_index(store_options(&config)).map_err(|e| open_error(&config, e))?;
    eprintln!("afs: index rebuilt, {buckets} buckets");
    Ok(())
}

fn serve() -> Result<(), Box<dyn Error>> {
    let config = Config::from_lookup(env)?;
    // Before the server is ready, so that no early signal is missed.
    let mut signals = Signals::new([SIGTERM, SIGINT])?;

    if !config.sync {
        eprintln!("afs: AFS_SYNC=none, a power failure can lose or damage recent writes");
    }
    let store = Store::open(store_options(&config)).map_err(|e| open_error(&config, e))?;
    let service = Arc::new(Service {
        verifier: Verifier::new(config.access_key, config.secret_key, config.region.clone()),
        region: config.region,
        etag: config.etag,
        domain: config.domain,
    });
    let shutdown = Shutdown::new();
    let server = Server::start_with(
        ServerConfig {
            addr: config.addr,
            workers: config.workers,
            io: config.io,
            max_conns_per_worker: MAX_CONNS_PER_WORKER,
        },
        shutdown.clone(),
        {
            let store = store.clone();
            move |i| {
                let worker = Rc::new(Worker::new(service.clone(), store.worker(i)));
                Ok(move |conn| serve_conn(worker.clone(), conn, Limits::default()))
            }
        },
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
        store.close()?;
        Ok(())
    } else {
        Err("a worker failed, or connections did not finish in time".into())
    }
}
