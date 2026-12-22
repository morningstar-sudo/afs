//! Server configuration, read from `AFS_*` environment variables.

use std::fmt;
use std::net::SocketAddr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoMode {
    Auto,
    Uring,
    Epoll,
}

pub struct Config {
    pub access_key: String,
    #[allow(dead_code)] // read by the server from Task 8 on
    pub secret_key: String,
    pub addr: SocketAddr,
    pub region: String,
    pub workers: usize,
    pub io: IoMode,
}

/// Leaves the secret out, so that logging a config can never leak it.
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("access_key", &self.access_key)
            .field("secret_key", &"<hidden>")
            .field("addr", &self.addr)
            .field("region", &self.region)
            .field("workers", &self.workers)
            .field("io", &self.io)
            .finish()
    }
}

#[derive(Debug)]
pub struct ConfigError {
    pub var: &'static str,
    pub reason: String,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.var, self.reason)
    }
}

impl Config {
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
        let required = |var| {
            get(var).filter(|v| !v.is_empty()).ok_or(ConfigError {
                var,
                reason: "must be set and not empty".into(),
            })
        };
        // An empty value means "use the default", as compose files often pass one.
        let optional = |var: &str| get(var).filter(|v| !v.is_empty());

        Ok(Config {
            access_key: required("AFS_ACCESS_KEY")?,
            secret_key: required("AFS_SECRET_KEY")?,
            addr: parse_addr(optional("AFS_ADDR"))?,
            region: optional("AFS_REGION").unwrap_or_else(|| "us-east-1".into()),
            workers: match optional("AFS_WORKERS") {
                None => std::thread::available_parallelism().map_or(1, |n| n.get()),
                Some(v) => match v.parse() {
                    Ok(n @ 1..=1024) => n,
                    _ => return Err(invalid("AFS_WORKERS", &v, "a number from 1 to 1024")),
                },
            },
            io: match optional("AFS_IO").as_deref() {
                None | Some("auto") => IoMode::Auto,
                Some("uring") => IoMode::Uring,
                Some("epoll") => IoMode::Epoll,
                Some(v) => return Err(invalid("AFS_IO", v, "auto, uring or epoll")),
            },
        })
    }
}

fn parse_addr(value: Option<String>) -> Result<SocketAddr, ConfigError> {
    let v = value.unwrap_or_else(|| "0.0.0.0:9000".into());
    v.parse()
        .map_err(|_| invalid("AFS_ADDR", &v, "an address like 0.0.0.0:9000"))
}

fn invalid(var: &'static str, value: &str, want: &str) -> ConfigError {
    ConfigError {
        var,
        reason: format!("{value:?} is not valid, expected {want}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    const KEYS: [(&str, &str); 2] = [
        ("AFS_ACCESS_KEY", "afsadmin"),
        ("AFS_SECRET_KEY", "afssecret123"),
    ];

    fn cfg(vars: &[(&str, &str)]) -> Result<Config, ConfigError> {
        let m: HashMap<_, _> = vars.iter().copied().collect();
        Config::from_lookup(|k| m.get(k).map(|v| v.to_string()))
    }

    #[test]
    fn defaults() {
        let c = cfg(&KEYS).unwrap();
        assert_eq!(c.addr, "0.0.0.0:9000".parse().unwrap());
        assert_eq!(c.region, "us-east-1");
        assert_eq!(
            c.workers,
            std::thread::available_parallelism().unwrap().get()
        );
        assert!(matches!(c.io, IoMode::Auto));
    }

    #[test]
    fn missing_or_empty_keys_are_errors() {
        assert_eq!(cfg(&KEYS[..1]).unwrap_err().var, "AFS_SECRET_KEY");
        assert_eq!(
            cfg(&[("AFS_ACCESS_KEY", ""), KEYS[1]]).unwrap_err().var,
            "AFS_ACCESS_KEY"
        );
    }

    #[test]
    fn bad_values_name_the_variable() {
        for (k, v) in [
            ("AFS_ADDR", "nope"),
            ("AFS_WORKERS", "0"),
            ("AFS_WORKERS", "x"),
            ("AFS_IO", "kqueue"),
        ] {
            assert_eq!(cfg(&[KEYS[0], KEYS[1], (k, v)]).unwrap_err().var, k);
        }
    }

    #[test]
    fn debug_output_hides_secret() {
        assert!(!format!("{:?}", cfg(&KEYS).unwrap()).contains("afssecret123"));
    }
}
