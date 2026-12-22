#![forbid(unsafe_code)]

mod config;

use std::process::ExitCode;

fn main() -> ExitCode {
    match config::Config::from_lookup(|k| std::env::var(k).ok()) {
        Ok(config) => {
            eprintln!("afs: {config:?}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("afs: {e}");
            ExitCode::FAILURE
        }
    }
}
